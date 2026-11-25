import json
import shutil
import unittest
import uuid
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from zipfile import ZipFile

import build_release


class ReleaseTests(unittest.TestCase):
    @patch("build_release.bump_package_version")
    @patch("build_release.subprocess.run")
    @patch("build_release.shutil.which", return_value="git")
    def test_clean_tree_skips_release(self, _which, run, bump):
        run.return_value = SimpleNamespace(returncode=0)
        build_release.main()
        bump.assert_not_called()
        self.assertEqual(run.call_count, 2)

    @patch("build_release.commit_release")
    @patch("build_release.build_release")
    @patch("build_release.bump_package_version", return_value="1.2.3")
    @patch("build_release.validate_runtime_files")
    @patch("build_release.validate_contract_metadata")
    @patch("build_release.subprocess.run")
    @patch("build_release.shutil.which", return_value="git")
    def test_staged_change_builds_release(self, _which, run, _metadata, _runtime, _bump, build, commit):
        run.side_effect = [SimpleNamespace(returncode=0), SimpleNamespace(returncode=1)]
        build_release.main()
        build.assert_called_once_with("1.2.3")
        commit.assert_called_once_with("1.2.3")

    @patch("build_release.build_release_zip")
    @patch("build_release.build_vsix")
    @patch("build_release.write_release_version")
    @patch("build_release.rebuild_runtime")
    def test_runtime_is_copied_before_packaging(self, rebuild, manifest, vsix, archive):
        calls = []
        rebuild.side_effect = lambda *_: calls.append("copy")
        manifest.side_effect = lambda *_: calls.append("manifest")
        vsix.side_effect = lambda *_: calls.append("vsix")
        archive.return_value = "archive"
        with patch("build_release.RELEASE_DIR", MagicMock()):
            build_release.build_release("1.2.3")
        self.assertEqual(calls, ["copy", "manifest", "vsix"])

    def test_release_zip_excludes_files_outside_the_deployment_package(self):
        directory = build_release.ROOT / "tmp" / f"release-test-{uuid.uuid4().hex}"
        directory.mkdir(parents=True)
        self.addCleanup(shutil.rmtree, directory)
        release = directory / "release"
        runtime = release / "runtime"
        expected = {"README.md", "codex-usage-monitor-1.2.3.vsix", "version.json", "runtime/monitor.py"}
        for name in (expected - {"version.json"}) | {"local-notes.txt", "runtime/stale.py", "runtime/local-cache/extra.json"}:
            path = release / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(b"fixture")
        with patch.multiple(build_release, RELEASE_DIR=release, RUNTIME_DIR=runtime, RELEASE_PACK_DIR=directory / "release_pack", RUNTIME_PACKAGE_FILES=("monitor.py",)):
            build_release.write_release_version("1.2.3")
            output = build_release.build_release_zip("1.2.3")
        with ZipFile(output) as archive:
            self.assertCountEqual(archive.namelist(), expected)
            self.assertEqual(set(json.loads(archive.read("version.json"))["files"]), {"monitor.py"})


if __name__ == "__main__":
    unittest.main()
