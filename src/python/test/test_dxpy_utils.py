#!/usr/bin/env python3
# -*- coding: utf-8 -*-
#
# Copyright (C) 2013-2016 DNAnexus, Inc.
#
# This file is part of dx-toolkit (DNAnexus platform client libraries).
#
#   Licensed under the Apache License, Version 2.0 (the "License"); you may not
#   use this file except in compliance with the License. You may obtain a copy
#   of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
#   WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
#   License for the specific language governing permissions and limitations
#   under the License.

from __future__ import print_function, unicode_literals, division, absolute_import

import unittest, time, json, re, os, shutil, stat, subprocess, sys, tempfile
import dateutil.parser
import dxpy
from dxpy import AppError, AppInternalError, DXError, DXFile, DXRecord
from dxpy.utils import (exec_utils, genomic_utils, response_iterator, get_futures_threadpool, DXJSONEncoder,
                        normalize_timedelta, normalize_time_input, config, Nonce)
from dxpy.utils.exec_utils import DXExecDependencyInstaller
from dxpy.utils.pretty_print import flatten_json_array
import dxpy_testutil as testutil
from dxpy.system_requirements import SystemRequirementsDict

# TODO: unit tests for dxpy.utils.get_field_from_jbor, get_job_from_jbor, is_job_ref


class TestErrorSanitizing(unittest.TestCase):
    def test_error_sanitizing(self):
        # ASCII str
        self.assertEqual(exec_utils._safe_unicode(ValueError("foo")), "foo")
        # UTF-8 encoded str
        self.assertEqual(exec_utils._safe_unicode(ValueError("crème".encode("utf-8"))),
                         "b'cr\\xc3\\xa8me'")
        # Unicode obj
        self.assertEqual(exec_utils._safe_unicode(ValueError("brûlée")), "br\xfbl\xe9e")
        # Not UTF-8
        expected = "b'Invalid read name: D\\xd1\\xc1n\\xe8x\\xfbs'"
        self.assertEqual(exec_utils._safe_unicode(ValueError("Invalid read name: DÑÁnèxûs".encode("ISO-8859-1"))), expected)

    def test_formatting_exceptions(self):
        self.assertEqual(exec_utils._format_exception_message(ValueError("foo")), "ValueError: foo")
        self.assertEqual(exec_utils._format_exception_message(AppError("foo")), "foo")

class TestGenomicUtils(unittest.TestCase):
    def test_reverse_complement(self):
        self.assertEqual(b"TTTTAAACCG", genomic_utils.reverse_complement(b"CGGTTTAAAA"))
        self.assertEqual(b"TTTTAAACCG", genomic_utils.reverse_complement("CGGTTTAAAA"))
        self.assertEqual(b"TTTTAAACCG", genomic_utils.reverse_complement(b"cggtttaaaa"))
        self.assertEqual(b"TTTTAAACCG", genomic_utils.reverse_complement("cggtttaaaa"))
        self.assertEqual(b"NNNNNTTTTAAACCG", genomic_utils.reverse_complement(b"CGGTTTAAAANNNNN"))
        self.assertEqual(b"NNNNNTTTTAAACCG", genomic_utils.reverse_complement("CGGTTTAAAANNNNN"))
        with self.assertRaises(ValueError):
            genomic_utils.reverse_complement("oops")

class TestResponseIterator(unittest.TestCase):
    def test_basic_iteration(self):
        def task(i, sleep_for=1):
            print("Task", i, "sleeping for", sleep_for)
            time.sleep(sleep_for)
            return i

        def tasks():
            for i in range(8):
                yield task, [i], {"sleep_for": i/8.0}

        for i, res in enumerate(response_iterator(tasks(), get_futures_threadpool(3))):
            self.assertEqual(i, res)
        for i, res in enumerate(response_iterator(tasks(), get_futures_threadpool(5))):
            self.assertEqual(i, res)
        for i, res in enumerate(response_iterator(tasks(), get_futures_threadpool(5), max_active_tasks=2)):
            self.assertEqual(i, res)
        for i, res in enumerate(response_iterator(tasks(), get_futures_threadpool(5), max_active_tasks=6)):
            self.assertEqual(i, res)

    def test_first_chunk_sequentially(self):
        pending_tasks = set()
        complete_tasks = set()

        def task(i):
            pending_tasks.add(i)
            if i >= 1:
                self.assertNotIn(0, pending_tasks, "Task 0 was pending during task %d" % i)
            time.sleep(1)
            complete_tasks.add(i)
            pending_tasks.remove(i)

        def tasks():
            for i in range(8):
                yield task, [i], {}

        #
        # |---0---|
        #           |---1---|
        #           |---2---|
        #           |---3---|
        #
        # Assert that 0 doesn't overlap with 1, 2, or 3
        list(response_iterator(tasks(), get_futures_threadpool(8), do_first_task_sequentially=True))


class TestDXUtils(unittest.TestCase):
    def test_dxjsonencoder(self):
        f = DXFile("file-" + "x"*24, project="project-" + "y"*24)
        r = DXRecord("record-" + "r"*24, project="project-" + "y"*24)
        data = {"a": [{"b": f}, r]}
        serialized = json.dumps(data, cls=DXJSONEncoder)
        self.assertEqual(serialized,
                         '{"a": [{"b": {"$dnanexus_link": "file-xxxxxxxxxxxxxxxxxxxxxxxx"}}, {"$dnanexus_link": "record-rrrrrrrrrrrrrrrrrrrrrrrr"}]}')

class TestEDI(DXExecDependencyInstaller):
    __test__ = False
    def __init__(self, *args, **kwargs):
        self.command_log, self.message_log = [], []
        DXExecDependencyInstaller.__init__(self, *args, **kwargs)

    def run(self, cmd, **kwargs):
        self.command_log.append(cmd)

    def log(self, message, **kwargs):
        self.message_log.append(message)

class TestDXExecDependsUtils(testutil.DXTestCaseCompat):
    def get_edi(self, run_spec, job_desc=None):
        return TestEDI(executable_desc={"runSpec": run_spec}, job_desc=job_desc if job_desc else {})

    def test_install_bundled_dependencies(self):
        bundled_depends_by_region = {
            "aws:us-east-1": [
                {"name": "asset.east", "id": {"$dnanexus_link": "file-asseteast"}}
            ],

            "azure:westus": [
                {"name": "asset.west", "id": {"$dnanexus_link": "file-assetwest"}}
            ]
        }
        edi = self.get_edi({"bundledDependsByRegion": bundled_depends_by_region},
                           job_desc={"region": "aws:us-east-1"})
        with self.assertRaisesRegex(DXError, 'file-asseteast'):
            # Asserts that we attempted to download the correct file.
            edi.install()
        edi = self.get_edi({"bundledDependsByRegion": bundled_depends_by_region},
                           job_desc={"region": "azure:westus"})
        with self.assertRaisesRegex(DXError, 'file-assetwest'):
            edi.install()
        with self.assertRaisesRegex(KeyError, 'aws:eu-central-1'):
            self.get_edi({"bundledDependsByRegion": bundled_depends_by_region},
                         job_desc={"region": "aws:eu-central-1"})

    def test_dx_execdepends_installer(self):
        def assert_cmd_ran(edi, regexp):
            self.assertRegex("\n".join(edi.command_log), regexp)

        def assert_log_contains(edi, regexp):
            self.assertRegex("\n".join(edi.message_log), regexp)

        with self.assertRaisesRegex(AppInternalError, 'Expected field "runSpec" to be present'):
            DXExecDependencyInstaller({}, {})

        with self.assertRaisesRegex(AppInternalError, 'Expected field "name" to be present'):
            self.get_edi({"dependencies": [{"foo": "bar"}]})

        edi = self.get_edi({"dependencies": [{"name": "foo", "package_manager": "cran", "version": "1.2.3"}]})
        edi.install()
        assert_cmd_ran(edi, "R -e .+ install.packages.+devtools.+install_version.+foo.+version.+1.2.3")

        with self.assertRaisesRegex(AppInternalError, 'does not have a "url" field'):
            self.get_edi({"dependencies": [{"name": "foo", "package_manager": "git"}]})

        edi = self.get_edi({"execDepends": [{"name": "git"}], "dependencies": [{"name": "tmux"}]})
        edi.install()
        assert_cmd_ran(edi, r"apt-get install --yes --no-install-recommends -o Dpkg::Options::=\"--force-confdef\" -o Dpkg::Options::=\"--force-confold\" git tmux")

        edi = self.get_edi({"execDepends": [], "bundledDepends": [], "dependencies": []})
        edi.install()

        edi = self.get_edi({"dependencies": [{"name": "pytz", "package_manager": "pip", "version": "2014.7"},
                                             {"name": "certifi", "package_manager": "pip", "stages": ["main"]},
                                             {"name": "tmux", "package_manager": "apt"},
                                             {"name": "rake", "package_manager": "gem", "version": "10.3.2"},
                                             {"name": "nokogiri", "package_manager": "gem", "stages": ["main"]},
                                             {"name": "Module::Provision", "package_manager": "cpan", "version": "0.36.1"},
                                             {"name": "LWP::MediaTypes", "package_manager": "cpan"},
                                             {"name": "RJSONIO", "package_manager": "cran"},
                                             {"name": "plyr", "package_manager": "cran", "version": "1.8.1"},
                                             {"name": "ggplot2", "package_manager": "cran", "stages": ["main"],
                                              "version": "1.0.1"},
                                             {"name": "r1", "id": {"$dnanexus_link": "record-123"}},
                                             {"name": "g1",
                                              "package_manager": "git",
                                              "url": "https://github.com/dnanexus/oauth2-demo"},
                                             {"name": "g2",
                                              "package_manager": "git",
                                              "url": "https://github.com/dnanexus/bwa",
                                              "tag": "production",
                                              "destdir": "/tmp/ee-edi-test-bwa",
                                              "buld_commands": "echo build bwa here",
                                              "stages": ["main"]}]})
        edi.install()
        assert_cmd_ran(edi, re.escape("pip install --upgrade pytz==2014.7 certifi"))
        assert_cmd_ran(edi, r"apt-get install --yes --no-install-recommends -o Dpkg::Options::=\"--force-confdef\" -o Dpkg::Options::=\"--force-confold\" tmux")
        assert_cmd_ran(edi, re.escape("gem install rake --version 10.3.2 && gem install nokogiri"))
        assert_cmd_ran(edi, "R -e .+ install.packages.+\"RJSONIO\".+install_version.+\"ggplot2\".+version=\"1.0.1\"")
        assert_log_contains(edi, 'Skipping bundled dependency "r1" because it does not refer to a file')
        assert_cmd_ran(edi, re.escape("cd $(mktemp -d) && git clone https://github.com/dnanexus/oauth2-demo"))
        assert_cmd_ran(edi, "cd /tmp/ee-edi-test-bwa && git clone https://github.com/dnanexus/bwa")
        assert_cmd_ran(edi, "git checkout production")

        edi = self.get_edi({"execDepends": [{"name": "w00t", "stages": ["foo", "bar"]},
                                            {"name": "f1", "id": {"$dnanexus_link": "file-123"}, "stages": ["xyzzt"]}]})
        edi.install()
        self.assertNotRegex("\n".join(edi.command_log), "w00t")
        for name in "w00t", "f1":
            assert_log_contains(edi,
                                r"Skipping dependency {} because it is inactive in stage \(function\) main".format(name))

        edi = self.get_edi({"execDepends": [{"name": "git", "stages": ["foo", "bar"]}]},
                           job_desc={"function": "foo"})
        edi.install()
        assert_cmd_ran(edi, r"apt-get install --yes --no-install-recommends -o Dpkg::Options::=\"--force-confdef\" -o Dpkg::Options::=\"--force-confold\" git")

        # Job describe dict must contain "region" if the run specification
        # contains "bundledDependsByRegion".
        bundled_depends_by_region = {
            "aws:us-east-1": [
                {"name": "asset.east", "id": {"$dnanexus_link": "file-asseteast"}}
            ]
        }
        with self.assertRaisesRegex(DXError, 'region.*job description'):
            self.get_edi({"bundledDependsByRegion": bundled_depends_by_region})

        bundled_depends_by_region = {
            "aws:us-east-1": []
        }
        with self.assertRaisesRegex(DXError, 'region.*job description'):
            self.get_edi({"bundledDependsByRegion": bundled_depends_by_region})

        # Job describe dict may specify or omit "region" if
        # "bundledDependsByRegion" is not in run specification.
        edi = self.get_edi({}, job_desc={"region": "azure:westus"})
        edi.install()

        edi = self.get_edi({}, job_desc={})
        edi.install()


class TestTimeUtils(unittest.TestCase):
    def test_normalize_timedelta(self):
        for i, o in (("-15", -15000),
                     ("15", 15000),
                     ("15s", 15000),
                     ("0", 0),
                     ("0w", 0),
                     ("1m", 1000*60),
                     ("1M", 1000*60*60*24*30),
                     ("-1w", -1000*60*60*24*7)):
            self.assertEqual(normalize_timedelta(i), o)

    def test_strings_vs_ints(self):
        # This is potentially confusing; it would be nice to have two
        # separate methods, or a flag to control the interpretation of
        # the field when a string with no suffix is supplied.

        # "dx login" can supply this form
        self.assertEqual(normalize_time_input("1414141414", default_unit='s'), 1414141414000)   # interpreted as sec
        # "dx find ... --created-*" can supply this form
        self.assertEqual(normalize_time_input("1234567890"), 1234567890)  # interpreted as ms
        self.assertEqual(normalize_time_input(1414141414000), 1414141414000)  # interpreted as ms

    def test_normalize_time_input(self):
        # TODO: Add tests for negative time inputs e.g. "-12345", -12345, "-5d"

        for i, o in ((12345678, 12345678),
                     ("0", 0),
                     ("12345678", 12345678),
                     ("15s", 15 * 1000),
                     ("1d", (24 * 60 * 60 * 1000)),
                     ("0w", 0),
                     ("2015-10-01", int(time.mktime(dateutil.parser.parse("2015-10-01").timetuple()) * 1000))):
            self.assertEqual(normalize_time_input(i), o)

        # Test default_unit='s'
        for i, o in ((12345678, 12345678 * 1000),
                     ("12345678", 12345678 * 1000),
                     ("15s", 15 * 1000),
                     ("1d", (24 * 60 * 60 * 1000)),
                     ("0w", 0),
                     ("2015-10-01", int(time.mktime(dateutil.parser.parse("2015-10-01").timetuple()) * 1000))):
            self.assertEqual(normalize_time_input(i, default_unit='s'), o)

        with self.assertRaises(ValueError):
            normalize_time_input("1223*")
        with self.assertRaises(ValueError):
            normalize_time_input("12345", default_unit='h')
        with self.assertRaises(ValueError):
            normalize_time_input(12345, default_unit='h')
        with self.assertRaises(ValueError):
            normalize_time_input("1234.5678")
        with self.assertRaises(ValueError):
            normalize_time_input(1234.5678)


class TestDXConfig(unittest.TestCase):
    def test_dxconfig(self):
        environ_backup = os.environ.copy()
        try:
            c = config.DXConfig()
            for var in c.VAR_NAMES:
                value = '{"foo": "bar"}'
                c[var] = value
                if var in c.CORE_VAR_NAMES - {"DX_SECURITY_CONTEXT", "DX_WORKSPACE_ID"}:
                    self.assertEqual(getattr(dxpy, var.lstrip("DX_")), value)
                elif var == "DX_SECURITY_CONTEXT":
                    self.assertEqual(json.dumps(dxpy.SECURITY_CONTEXT), value)
                c.write(var, None)
                del c[var]
            c.update(DX_CLI_WD="/wd")
            self.assertIn("DX_CLI_WD", c)
            self.assertEqual(c["DX_CLI_WD"], "/wd")
            self.assertEqual(c.pop("DX_CLI_WD"), "/wd")
            self.assertEqual(c.pop("DX_CLI_WD", None), None)
            self.assertIn("DXConfig object at", repr(c))
            c.update(c.defaults)
            self.assertEqual(len(c), len(list(c)))
            del c[list(c.defaults.keys())[0]]
            self.assertEqual(len(c), len(list(c)))
            dxpy.config["DX_PROJECT_CONTEXT_NAME"] = None
            self.assertEqual(os.environ["DX_PROJECT_CONTEXT_NAME"], "")
        finally:
            os.environ.update(environ_backup)
            dxpy.config.__init__(suppress_warning=True)

class TestDXConfigSessionOnly(unittest.TestCase):
    def setUp(self):
        self.tmp_dir = tempfile.mkdtemp()
        self.conf_dir = os.path.join(self.tmp_dir, "conf")
        self.environ_backup = os.environ.copy()
        for var in list(os.environ):
            if var.startswith("DX_"):
                del os.environ[var]
        os.environ["DX_USER_CONF_DIR"] = self.conf_dir
        self.config = config.DXConfig(suppress_warning=True)

    def tearDown(self):
        os.environ.clear()
        os.environ.update(self.environ_backup)
        dxpy.config.__init__(suppress_warning=True)
        shutil.rmtree(self.tmp_dir, ignore_errors=True)

    def saved_wd(self, conf_dir):
        with open(os.path.join(conf_dir, "DX_CLI_WD")) as fd:
            return fd.read()

    def marker(self):
        return os.path.join(self.config.get_session_conf_dir(), config.DXConfig.SESSION_ONLY_MARKER)

    def test_save_skips_global_conf_only_while_marked(self):
        session_dir = self.config.get_session_conf_dir()
        self.config.write("DX_CLI_WD", "/a")
        self.assertEqual(self.saved_wd(self.conf_dir), "/a")
        self.assertEqual(self.saved_wd(session_dir), "/a")

        self.config.set_session_only(True)
        self.config.write("DX_CLI_WD", "/b")
        self.assertEqual(self.saved_wd(self.conf_dir), "/a")
        self.assertEqual(self.saved_wd(session_dir), "/b")

        self.config.set_session_only(False)
        self.assertFalse(os.path.exists(self.marker()))
        self.config.write("DX_CLI_WD", "/c")
        self.assertEqual(self.saved_wd(self.conf_dir), "/c")
        self.assertEqual(self.saved_wd(session_dir), "/c")

    def test_set_session_only_creates_private_conf_dir(self):
        self.config.set_session_only(True)
        self.assertTrue(os.path.exists(self.marker()))
        self.assertEqual(stat.S_IMODE(os.stat(self.conf_dir).st_mode), 0o700)

    def test_clear_removes_marker(self):
        self.config.set_session_only(True)
        self.config.clear()
        self.assertFalse(os.path.exists(self.marker()))

    def start_in_nested_shell(self, outer_marked):
        """
        Simulates running in a shell started from another shell that is logged in: the grandparent process
        has a session directory and the parent process has none. Returns (outer session dir, own session dir).
        """
        import psutil
        parent = psutil.Process(os.getpid()).parent()
        grandparent = parent.parent() if parent is not None else None
        if grandparent is None or grandparent.pid == 0:
            self.skipTest("needs a grandparent process")
        sessions_dir = os.path.join(self.conf_dir, "sessions")
        outer_dir = os.path.join(sessions_dir, str(grandparent.pid))
        os.makedirs(outer_dir)
        with open(os.path.join(outer_dir, "DX_CLI_WD"), "w") as fd:
            fd.write("/outer")
        if outer_marked:
            open(os.path.join(outer_dir, config.DXConfig.SESSION_ONLY_MARKER), "w").close()
        self.config = config.DXConfig(suppress_warning=True)
        self.assertEqual(self.config.get_session_conf_dir(), outer_dir)
        self.assertEqual(self.config["DX_CLI_WD"], "/outer")
        return outer_dir, os.path.join(sessions_dir, str(parent.pid))

    def test_session_only_in_nested_shell_leaves_outer_session_unchanged(self):
        outer_dir, own_dir = self.start_in_nested_shell(outer_marked=False)
        self.config.set_session_only(True)
        # The own session starts as a copy of the inherited settings
        self.assertEqual(self.saved_wd(own_dir), "/outer")
        self.config.write("DX_CLI_WD", "/inner")
        self.assertEqual(self.config.get_session_conf_dir(), own_dir)
        self.assertEqual(self.saved_wd(own_dir), "/inner")
        self.assertTrue(os.path.exists(os.path.join(own_dir, config.DXConfig.SESSION_ONLY_MARKER)))
        self.assertEqual(self.saved_wd(outer_dir), "/outer")
        self.assertFalse(os.path.exists(os.path.join(outer_dir, config.DXConfig.SESSION_ONLY_MARKER)))
        self.assertFalse(os.path.exists(os.path.join(self.conf_dir, "DX_CLI_WD")))

    def test_global_save_in_nested_shell_keeps_outer_session_only(self):
        outer_dir, own_dir = self.start_in_nested_shell(outer_marked=True)
        self.config.set_session_only(False)
        self.config.write("DX_CLI_WD", "/inner")
        self.assertEqual(self.saved_wd(own_dir), "/inner")
        self.assertEqual(self.saved_wd(self.conf_dir), "/inner")
        self.assertEqual(self.saved_wd(outer_dir), "/outer")
        self.assertTrue(os.path.exists(os.path.join(outer_dir, config.DXConfig.SESSION_ONLY_MARKER)))

    def test_save_in_nested_shell_without_login_leaves_outer_session_unchanged(self):
        outer_dir, own_dir = self.start_in_nested_shell(outer_marked=False)
        self.config.write("DX_CLI_WD", "/inner")
        self.assertEqual(self.config.get_session_conf_dir(), own_dir)
        self.assertEqual(self.saved_wd(own_dir), "/inner")
        self.assertEqual(self.saved_wd(self.conf_dir), "/inner")
        self.assertEqual(self.saved_wd(outer_dir), "/outer")
        self.assertFalse(os.path.exists(os.path.join(own_dir, config.DXConfig.SESSION_ONLY_MARKER)))

    def test_save_in_nested_shell_of_session_only_shell_stays_session_only(self):
        outer_dir, own_dir = self.start_in_nested_shell(outer_marked=True)
        self.config.write("DX_CLI_WD", "/inner")
        self.assertEqual(self.saved_wd(own_dir), "/inner")
        self.assertTrue(os.path.exists(os.path.join(own_dir, config.DXConfig.SESSION_ONLY_MARKER)))
        self.assertEqual(self.saved_wd(outer_dir), "/outer")
        self.assertFalse(os.path.exists(os.path.join(self.conf_dir, "DX_CLI_WD")))

class TestDXConfigClear(unittest.TestCase):
    """
    Simulates running in a shell started from another shell: the parent of this process stands for the child shell
    and its parent for the shell it was started from.
    """
    def setUp(self):
        try:
            import psutil
        except ImportError:
            self.skipTest("needs psutil")
        own_process = psutil.Process(os.getpid()).parent()
        outer_process = own_process.parent() if own_process is not None else None
        if outer_process is None or outer_process.pid == 0:
            self.skipTest("needs a grandparent process")

        self.tmp_dir = tempfile.mkdtemp()
        self.conf_dir = os.path.join(self.tmp_dir, "conf")
        sessions_dir = os.path.join(self.conf_dir, "sessions")
        self.own_dir = os.path.join(sessions_dir, str(own_process.pid))
        self.outer_dir = os.path.join(sessions_dir, str(outer_process.pid))
        self.environ_backup = os.environ.copy()
        for var in list(os.environ):
            if var.startswith("DX_"):
                del os.environ[var]
        os.environ["DX_USER_CONF_DIR"] = self.conf_dir

    def tearDown(self):
        os.environ.clear()
        os.environ.update(self.environ_backup)
        dxpy.config.__init__(suppress_warning=True)
        shutil.rmtree(self.tmp_dir, ignore_errors=True)

    def load(self):
        for var in config.DXConfig.VAR_NAMES:
            os.environ.pop(var, None)
        return config.DXConfig(suppress_warning=True)

    def write_wd(self, conf_dir, value):
        if not os.path.exists(conf_dir):
            os.makedirs(conf_dir)
        with open(os.path.join(conf_dir, "DX_CLI_WD"), "w") as fd:
            fd.write(value)

    def saved_wd(self, conf_dir):
        with open(os.path.join(conf_dir, "DX_CLI_WD")) as fd:
            return fd.read()

    def assert_cleared(self, c):
        self.assertEqual(c.get_session_conf_dir(), self.own_dir)
        self.assertEqual(os.listdir(self.own_dir), [])
        self.assertNotIn(c.get("DX_CLI_WD"), ("/outer", "/inner", "/user"))

    def test_clear_in_child_without_own_session_keeps_outer_session(self):
        self.write_wd(self.outer_dir, "/outer")
        c = self.load()
        self.assertEqual(c.get_session_conf_dir(), self.outer_dir)
        self.assertEqual(c["DX_CLI_WD"], "/outer")

        c.clear()
        self.assert_cleared(self.load())
        self.assertEqual(self.saved_wd(self.outer_dir), "/outer")

    def test_clear_in_child_with_own_session_keeps_outer_session(self):
        self.write_wd(self.outer_dir, "/outer")
        self.write_wd(self.own_dir, "/inner")
        c = self.load()
        self.assertEqual(c["DX_CLI_WD"], "/inner")

        c.clear()
        self.assert_cleared(self.load())
        self.assertEqual(self.saved_wd(self.outer_dir), "/outer")

    def test_clear_twice_keeps_outer_session(self):
        self.write_wd(self.outer_dir, "/outer")
        c = self.load()
        for _ in range(2):
            c.clear()
            c = self.load()
            self.assert_cleared(c)
            self.assertEqual(self.saved_wd(self.outer_dir), "/outer")

    def test_clear_removes_user_conf(self):
        self.write_wd(self.conf_dir, "/user")
        for name in ("environment", "environment.json", "DX_USERNAME", "DX_PROJECT_CONTEXT_NAME"):
            open(os.path.join(self.conf_dir, name), "w").close()
        c = self.load()
        self.assertEqual(c["DX_CLI_WD"], "/user")

        c.clear()
        for name in ("environment", "environment.json", "DX_CLI_WD", "DX_USERNAME", "DX_PROJECT_CONTEXT_NAME"):
            self.assertFalse(os.path.exists(os.path.join(self.conf_dir, name)), name)
        self.assert_cleared(self.load())

    def test_clear_without_conf_dir(self):
        self.assertFalse(os.path.exists(self.conf_dir))
        self.load().clear()
        self.assertEqual(os.listdir(self.own_dir), [])
        self.assertEqual(stat.S_IMODE(os.stat(self.own_dir).st_mode), 0o700)

    def test_save_after_clear_stays_in_child(self):
        self.write_wd(self.outer_dir, "/outer")
        self.load().clear()

        c = self.load()
        c.write("DX_CLI_WD", "/inner")
        self.assertEqual(self.saved_wd(self.own_dir), "/inner")
        self.assertEqual(self.saved_wd(self.conf_dir), "/inner")
        self.assertEqual(self.saved_wd(self.outer_dir), "/outer")
        self.assertEqual(self.load()["DX_CLI_WD"], "/inner")

    def test_clear_reset_in_child_keeps_outer_session(self):
        self.write_wd(self.outer_dir, "/outer")
        self.load().clear(reset=True)
        self.assertEqual(self.saved_wd(self.own_dir), "/")
        self.assertEqual(self.saved_wd(self.conf_dir), "/")
        self.assertEqual(self.saved_wd(self.outer_dir), "/outer")
        self.assertEqual(self.load()["DX_CLI_WD"], "/")

    def test_processes_started_from_cleared_child_are_cleared(self):
        self.write_wd(self.outer_dir, "/outer")
        self.load().clear()

        code = ("import dxpy; print(dxpy.config.get_session_conf_dir()); "
                "print(dxpy.config.get('DX_CLI_WD', ''))")
        env = {k: v for k, v in os.environ.items() if k not in config.DXConfig.VAR_NAMES}
        env["PYTHONPATH"] = os.pathsep.join(p for p in sys.path if p)
        out = subprocess.check_output([sys.executable, "-c", code], env=env).decode().splitlines()
        self.assertEqual(out[0], self.own_dir)
        self.assertNotEqual(out[1], "/outer")
        self.assertEqual(self.saved_wd(self.outer_dir), "/outer")

class TestPrettyPrint(unittest.TestCase):
    def test_flatten_json_array(self):
        json_string = (
            '{\n'
            '  "arr": [\n'
            '    "one",\n'
            '    2,\n'
            '    3.4,\n'
            '    "\\"five\\""\n'
            '  ],\n'
            '  "foo": {\n'
            '    "arr": [\n'
            '      "six",\n'
            '      7.8,\n'
            '      9,\n'
            '      "t\\"en"\n'
            '    ]\n'
            '  }\n'
            '}'
        )
        flattened_json_string_ref = (
            '{\n'
            '  "arr": ["one", 2, 3.4, "\\"five\\""],\n'
            '  "foo": {\n'
            '    "arr": ["six", 7.8, 9, "t\\"en"]\n'
            '  }\n'
            '}'
        )
        flatten_json_array(json_string, "arr")
        self.assertEqual(flattened_json_string_ref, flatten_json_array(json_string, "arr"))


class TestNonceGeneration(unittest.TestCase):
    def test_nonce_generator(self):
        nonce_list = []
        for i in range(0, 100):
            nonce_list.append(str(Nonce()))

        for nonce in nonce_list:
            self.assertTrue(len(nonce) > 0)
            self.assertTrue(len(nonce) <= 128)
            self.assertEqual(nonce_list.count(nonce), 1)

    def test_input_updater(self):
        input_params = {"p1": "v1", "p2": "v2"}
        updated_input = Nonce.update_nonce(input_params)
        self.assertIn("nonce", updated_input)

        nonce = str(Nonce())
        input_params.update({"nonce": nonce})
        updated_input = Nonce.update_nonce(input_params)
        self.assertIn("nonce", updated_input)
        self.assertEqual(nonce, updated_input["nonce"])

class TestSystemRequirementsDict(unittest.TestCase):

    def test_add(self):
        d1 = {'a': {'x': 'pqr'}}
        d2 = {'a': {'y': 'lmn'}, 'b': {'y': 'rst'}}
        srd1 = SystemRequirementsDict(d1)
        srd2 = SystemRequirementsDict(d2)
        added = srd1 + srd2
        expected = SystemRequirementsDict({'a': {'x': 'pqr', 'y': 'lmn'}, 'b': {'y': 'rst'}})
        self.assertDictEqual(expected.entrypoints, added.entrypoints)

        d1 = {}
        d2 = {'a': {'y': 'lmn'}, 'b': {'y': 'rst'}}
        srd1 = SystemRequirementsDict(d1)
        srd2 = SystemRequirementsDict(d2)
        added = srd1 + srd2
        expected = SystemRequirementsDict({'a': {'y': 'lmn'}, 'b': {'y': 'rst'}})
        self.assertDictEqual(expected.entrypoints, added.entrypoints)

        d1 = None
        d2 = {'a': {'y': 'lmn'}, 'b': {'y': 'rst'}}
        srd1 = SystemRequirementsDict(d1)
        srd2 = SystemRequirementsDict(d2)
        added = srd1 + srd2
        expected = SystemRequirementsDict({'a': {'y': 'lmn'}, 'b': {'y': 'rst'}})
        self.assertDictEqual(expected.entrypoints, added.entrypoints)

        d1 = None
        d2 = None
        srd1 = SystemRequirementsDict(d1)
        srd2 = SystemRequirementsDict(d2)
        added = srd1 + srd2
        expected = SystemRequirementsDict(None)
        self.assertEqual(expected.entrypoints, added.entrypoints)

    def test_override_cluster_spec_for_app_with_named_entrypoint(self):
        bootstrap_code = "import sys\n"
        cluster_spec_with_bootstrap = {"type": "spark",
                                            "version": "2.4.0",
                                            "initialInstanceCount": 2,
                                            "bootstrapScript": bootstrap_code}
        cluster_spec_no_bootstrap = {"type": "spark",
                                     "version": "2.4.0",
                                     "initialInstanceCount": 3}
        app_sys_reqs = {"main": {
                         "instanceType": "mem2_hdd2_x1",
                         "clusterSpec": cluster_spec_with_bootstrap},
                        "cluster_2": {
                         "instanceType": "mem2_hdd2_x4",
                         "clusterSpec": cluster_spec_no_bootstrap}
                       }
        app_srd = SystemRequirementsDict.from_sys_requirements(app_sys_reqs, _type='clusterSpec')

        # pass instance count with specific entry point
        runtime_srd = SystemRequirementsDict.from_instance_count({"cluster_2": "4"})
        cluster_spec_srd = app_srd.override_cluster_spec(runtime_srd)
        self.assertEqual(cluster_spec_srd.entrypoints['cluster_2']["clusterSpec"]["initialInstanceCount"], 4)
        self.assertEqual(cluster_spec_srd.entrypoints['cluster_2']["clusterSpec"]["version"], "2.4.0")
        self.assertEqual(cluster_spec_srd.entrypoints['cluster_2'].get('instanceType'), None)

        # pass instance count for all entry points ("*")
        runtime_srd = SystemRequirementsDict.from_instance_count(5)
        cluster_spec_srd = app_srd.override_cluster_spec(runtime_srd)
        self.assertEqual(cluster_spec_srd.entrypoints['cluster_2']["clusterSpec"]["initialInstanceCount"], 5)
        self.assertEqual(cluster_spec_srd.entrypoints['main']["clusterSpec"]["initialInstanceCount"], 5)
        self.assertEqual(cluster_spec_srd.entrypoints['main']["clusterSpec"]["bootstrapScript"], bootstrap_code)
        self.assertEqual(cluster_spec_srd.entrypoints['main'].get('instanceType'), None)
        self.assertEqual(cluster_spec_srd.entrypoints.get('*'), None)

        # pass instance count together with instance type
        runtime_srd = SystemRequirementsDict.from_instance_count({"main": "6"})
        cluster_spec_srd = app_srd.override_cluster_spec(runtime_srd)
        instance_type_srd = SystemRequirementsDict.from_instance_type({"main": "mem1_ssd1_x2"})
        added = (cluster_spec_srd + instance_type_srd).as_dict()
        self.assertEqual(added['main']["clusterSpec"]["initialInstanceCount"], 6)
        self.assertEqual(added['main']["clusterSpec"]["version"], "2.4.0")
        self.assertEqual(added['main']["instanceType"], "mem1_ssd1_x2")
        self.assertTrue("*" not in added)
        self.assertTrue("cluster_2" not in added)

    def test_override_cluster_spec_for_app_with_wildcard_entrypoint(self):
        bootstrap_code = "import sys\n"
        app_sys_reqs = {"*": {
                            "instanceType": "mem2_hdd2_x1",
                            "clusterSpec": {"type": "spark",
                                            "version": "2.4.0",
                                            "initialInstanceCount": 22,
                                            "bootstrapScript": bootstrap_code}},
                        "other": {
                            "instanceType": "mem2_hdd2_x2",
                            "clusterSpec": {"type": "spark",
                                            "version": "2.4.0",
                                            "initialInstanceCount": 33,
                                            "bootstrapScript": bootstrap_code}
                        }}
        app_srd = SystemRequirementsDict.from_sys_requirements(app_sys_reqs, _type='clusterSpec')

        # pass instance count with "*" entry point
        runtime_srd = SystemRequirementsDict.from_instance_count(8)
        cluster_spec_srd = app_srd.override_cluster_spec(runtime_srd)
        self.assertEqual(cluster_spec_srd.entrypoints['*']["clusterSpec"]["initialInstanceCount"], 8)
        self.assertEqual(cluster_spec_srd.entrypoints['*']["clusterSpec"]["bootstrapScript"], bootstrap_code)
        self.assertEqual(cluster_spec_srd.entrypoints['other']["clusterSpec"]["initialInstanceCount"], 8)
        self.assertEqual(cluster_spec_srd.entrypoints['other']["clusterSpec"]["bootstrapScript"], bootstrap_code)
        self.assertEqual(cluster_spec_srd.entrypoints['*'].get('instanceType'), None)

        # pass instance count with a named entry point
        runtime_srd = SystemRequirementsDict.from_instance_count({"main": 77})
        cluster_spec_srd = app_srd.override_cluster_spec(runtime_srd)
        self.assertEqual(cluster_spec_srd.entrypoints['main']["clusterSpec"]["initialInstanceCount"], 77)
        self.assertEqual(cluster_spec_srd.entrypoints['main']["clusterSpec"]["bootstrapScript"], bootstrap_code)
        self.assertEqual(cluster_spec_srd.entrypoints['main'].get('instanceType'), None)

        # pass instance count with a named entry point and instance type
        runtime_srd = SystemRequirementsDict.from_instance_count({"main": "42"})
        cluster_spec_srd = app_srd.override_cluster_spec(runtime_srd)
        instance_type_srd = SystemRequirementsDict.from_instance_type({"main": "mem1_ssd1_x2"})
        added = (cluster_spec_srd + instance_type_srd).as_dict()
        self.assertEqual(added['main']["clusterSpec"]["initialInstanceCount"], 42)
        self.assertEqual(added['main']["clusterSpec"]["bootstrapScript"], bootstrap_code)
        self.assertEqual(added['main']["instanceType"], "mem1_ssd1_x2")

        # pass instance count with a named and wildcard entry point and instance type
        runtime_srd = SystemRequirementsDict.from_instance_count({"main": "42", "*": "52"})
        cluster_spec_srd = app_srd.override_cluster_spec(runtime_srd)
        instance_type_srd = SystemRequirementsDict.from_instance_type({"main": "mem1_ssd1_x2"})
        added = (cluster_spec_srd + instance_type_srd).as_dict()
        self.assertEqual(added['main']["clusterSpec"]["initialInstanceCount"], 42)
        self.assertEqual(added['main']["clusterSpec"]["bootstrapScript"], bootstrap_code)
        self.assertEqual(added['main']["instanceType"], "mem1_ssd1_x2")
        self.assertEqual(added['*']["clusterSpec"]["initialInstanceCount"], 52)
        self.assertTrue("instanceType" not in added['*'])

    def test_override_cluster_spec_for_app_with_non_spark_entrypoint(self):
        bootstrap_code = "import sys\n"
        app_sys_reqs = {"non_spark_entry": {
                            "instanceType": "mem2_hdd2_x1"},
                        "spark_entry": {
                            "clusterSpec": {"type": "spark",
                                            "version": "2.4.0",
                                            "initialInstanceCount": 2,
                                            "bootstrapScript": bootstrap_code}}}
        app_srd = SystemRequirementsDict.from_sys_requirements(app_sys_reqs, _type='clusterSpec')

        # pass instance count with "*" entry point
        runtime_srd = SystemRequirementsDict.from_instance_count(8)
        cluster_spec_srd = app_srd.override_cluster_spec(runtime_srd)
        self.assertEqual(cluster_spec_srd.entrypoints['spark_entry']["clusterSpec"]["initialInstanceCount"], 8)
        self.assertEqual(cluster_spec_srd.entrypoints['spark_entry']["clusterSpec"]["bootstrapScript"], bootstrap_code)
        self.assertEqual(cluster_spec_srd.entrypoints['spark_entry'].get('instanceType'), None)
        self.assertTrue("*" not in cluster_spec_srd.entrypoints)
        self.assertTrue("non_spark_entry" not in cluster_spec_srd.entrypoints)

        # pass instance count and instance type
        runtime_srd = SystemRequirementsDict.from_instance_count({"spark_entry": "422", "*": "522"})
        cluster_spec_srd = app_srd.override_cluster_spec(runtime_srd)
        instance_type_srd = SystemRequirementsDict.from_instance_type({"*": "mem1_ssd1_x2",
                                                                  "spark_entry": "mem1_ssd1_x4",
                                                                  "no_spark_entry": "mem1_ssd1_x8"})
        added = (cluster_spec_srd + instance_type_srd).as_dict()
        expected = {
                    'spark_entry': {
                            'clusterSpec': {
                                    'bootstrapScript': 'import sys\n',
                                    'version': '2.4.0',
                                    'type': 'spark',
                                    'initialInstanceCount': 422},
                            'instanceType': 'mem1_ssd1_x4'},
                    '*': {
                            'instanceType': 'mem1_ssd1_x2'},
                    'no_spark_entry': {
                            'instanceType': 'mem1_ssd1_x8'
                    }}
        self.assertEqual(added, expected)

    def test_from_instance_type(self):
        d1 = None
        d2 = None
        srd1 = SystemRequirementsDict(d1)
        srd2 = SystemRequirementsDict.from_instance_type(d2)
        added = srd1 + srd2
        expected = SystemRequirementsDict(None)
        self.assertEqual(expected.entrypoints, added.entrypoints)


class TestNoProxy(unittest.TestCase):
    PROXY_VARS = ('http_proxy', 'HTTP_PROXY', 'https_proxy', 'HTTPS_PROXY', 'no_proxy', 'NO_PROXY')
    # Nothing listens on this port, so any request routed through the proxy fails
    DEAD_PROXY = 'http://127.0.0.1:9'

    def setUp(self):
        self.saved_env = {k: os.environ.pop(k) for k in self.PROXY_VARS if k in os.environ}
        self._reset_pool_managers()

    def tearDown(self):
        for k in self.PROXY_VARS:
            os.environ.pop(k, None)
        os.environ.update(self.saved_env)
        self._reset_pool_managers()

    @staticmethod
    def _reset_pool_managers():
        dxpy._pool_manager = None
        dxpy._direct_pool_manager = None

    def test_should_bypass_proxy(self):
        os.environ['no_proxy'] = '10.0.3.1, .example.com,localhost:8080'
        self.assertTrue(dxpy._should_bypass_proxy('http://10.0.3.1:8124/system/findDataObjects'))
        self.assertTrue(dxpy._should_bypass_proxy('https://api.example.com/file-xxxx/download'))
        self.assertTrue(dxpy._should_bypass_proxy('http://localhost:8080/'))
        self.assertFalse(dxpy._should_bypass_proxy('http://localhost:9090/'))
        self.assertFalse(dxpy._should_bypass_proxy('https://api.dnanexus.com/system/whoami'))
        self.assertFalse(dxpy._should_bypass_proxy('not a url'))

        del os.environ['no_proxy']
        os.environ['NO_PROXY'] = '*'
        self.assertTrue(dxpy._should_bypass_proxy('https://api.dnanexus.com/system/whoami'))

        del os.environ['NO_PROXY']
        self.assertFalse(dxpy._should_bypass_proxy('http://10.0.3.1:8124/'))

    def test_pool_manager_selection(self):
        import urllib3
        os.environ['https_proxy'] = self.DEAD_PROXY
        proxied = dxpy._get_pool_manager(None, None, None)
        direct = dxpy._get_pool_manager(None, None, None, bypass_proxy=True)
        self.assertIsInstance(proxied, urllib3.ProxyManager)
        self.assertNotIsInstance(direct, urllib3.ProxyManager)
        self.assertIs(direct, dxpy._get_pool_manager(None, None, None, bypass_proxy=True))
        self.assertIsNot(direct, proxied)

        uncached = dxpy._get_pool_manager(False, None, None, bypass_proxy=True)
        self.assertNotIsInstance(uncached, urllib3.ProxyManager)

    def test_request_to_no_proxy_host_skips_proxy(self):
        import threading
        from http.server import BaseHTTPRequestHandler, HTTPServer

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                self.rfile.read(int(self.headers.get('Content-Length', 0)))
                body = b'{"ok": true}'
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        server = HTTPServer(('127.0.0.1', 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        url = 'http://127.0.0.1:{0}/system/findDataObjects'.format(server.server_port)
        try:
            os.environ['https_proxy'] = self.DEAD_PROXY
            os.environ['no_proxy'] = '127.0.0.1'
            result = dxpy.DXHTTPRequest(url, {}, prepend_srv=False, auth=None, max_retries=0)
            self.assertEqual(result, {'ok': True})

            del os.environ['no_proxy']
            self._reset_pool_managers()
            with self.assertRaises(Exception):
                dxpy.DXHTTPRequest(url, {}, prepend_srv=False, auth=None, max_retries=0)
        finally:
            server.shutdown()
            server.server_close()


class TestReadOnlyPermissionDenied(unittest.TestCase):
    """The API server refuses a read-only token used for a write with PermissionDenied, which dxpy raises as is."""

    def request_with_error(self, error_type, message):
        import threading
        import traceback
        from http.server import BaseHTTPRequestHandler, HTTPServer
        from unittest import mock

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                self.rfile.read(int(self.headers.get('Content-Length', 0)))
                body = json.dumps({"error": {"type": error_type, "message": message}}).encode()
                self.send_response(401)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        server = HTTPServer(('127.0.0.1', 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        url = 'http://127.0.0.1:{0}/project-xxxx/newFolder'.format(server.server_port)
        try:
            with mock.patch.dict(os.environ, {'no_proxy': '127.0.0.1'}), \
                    mock.patch.object(dxpy, '_pool_manager', None), \
                    mock.patch.object(dxpy, '_direct_pool_manager', None):
                with self.assertRaises(dxpy.exceptions.PermissionDenied) as cm:
                    dxpy.DXHTTPRequest(url, {}, prepend_srv=False, auth=None, max_retries=0)
        finally:
            server.shutdown()
            server.server_close()
        return cm.exception, "".join(traceback.format_exception_only(type(cm.exception), cm.exception)).strip()

    def test_read_only_refusal_shows_server_message(self):
        error, printed = self.request_with_error("PermissionDenied",
                                                 "A read-only token cannot be used to perform this action")
        self.assertIs(type(error), dxpy.exceptions.PermissionDenied)
        self.assertIn("A read-only token cannot be used to perform this action", printed)

    def test_other_permission_denied_keeps_server_message(self):
        error, printed = self.request_with_error("PermissionDenied", "Not allowed to write to project-xxxx")
        self.assertIs(type(error), dxpy.exceptions.PermissionDenied)
        self.assertIn("Not allowed to write to project-xxxx", printed)
        self.assertNotIn("read-only", printed)


if __name__ == '__main__':
    unittest.main()
