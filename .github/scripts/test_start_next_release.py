"""Fixture tests for the DEVELOPING guard in `start-next-release.sh`.

Run: PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s .github/scripts -p 'test_*.py'
"""
import os
import shutil
import subprocess
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPT = os.path.join(HERE, "start-next-release.sh")

FLOOR_OK = """\
/// developed as ([`DEVELOPING`]).
pub const DEVELOPING: Release = Release::new(0, 5, 0);
fn of_this_binary() -> Self {
    Self::new(
        crate::handover::BINARY_VERSION,
        DEVELOPING,
        Arc::from([]),
    )
}
fn t() {
    assert!(DEVELOPING >= BASELINE);
    assert_eq!(
        DEVELOPING,
        x
    );
    // mentions DEVELOPING in a comment
}
"""
REGISTRY_OK = "// DEVELOPING is not used here\nA => Release::new(0, 4, 0),\n"


class GuardTest(unittest.TestCase):
    def run_script(self, registry, floor=FLOOR_OK, nxt="0.6.0"):
        tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, tmp)
        os.makedirs(os.path.join(tmp, ".github/scripts"))
        os.makedirs(os.path.join(tmp, "trellis/src/defs"))
        shutil.copy(SCRIPT, os.path.join(tmp, ".github/scripts/"))
        for name, body in (("registry.rs", registry), ("floor.rs", floor)):
            with open(os.path.join(tmp, "trellis/src/defs", name), "w") as f:
                f.write(body)
        subprocess.run(["git", "init", "-q", tmp], check=True)
        r = subprocess.run(
            ["bash", os.path.join(tmp, ".github/scripts/start-next-release.sh"), nxt],
            capture_output=True, text=True,
        )
        return r, tmp

    def test_clean_tree_bumps(self):
        r, tmp = self.run_script(REGISTRY_OK)
        self.assertEqual(r.returncode, 0, r.stderr)
        with open(os.path.join(tmp, "trellis/src/defs/floor.rs")) as f:
            self.assertIn("Release::new(0, 6, 0)", f.read())

    def test_flags_every_form(self):
        forms = [
            "X => DEVELOPING,",
            "X => super::floor::DEVELOPING,",
            "X => crate::defs::floor::DEVELOPING,",
            "X => floor::DEVELOPING,",
            "use super::floor::DEVELOPING as D;",
            "X => if c { DEVELOPING } else { BASELINE },",
            "X => Some(DEVELOPING),",
            "X => BASELINE.max(DEVELOPING),",
            "X => {\n        DEVELOPING\n    }",
            "X => foo(\n        DEVELOPING,\n    ),",
        ]
        for form in forms:
            with self.subTest(form=form):
                r, _ = self.run_script(REGISTRY_OK + form + "\n")
                self.assertEqual(r.returncode, 1, r.stderr)
                self.assertIn("stamp a feature with DEVELOPING", r.stderr)

    def test_flags_floor_rs_feature_arm(self):
        r, _ = self.run_script(REGISTRY_OK, FLOOR_OK + "fn f() { X => Some(DEVELOPING) }\n")
        self.assertEqual(r.returncode, 1, r.stderr)

    def test_ignores_comment_lines_and_trailing_comments(self):
        r, _ = self.run_script(REGISTRY_OK + "A => B, // not DEVELOPING\n/// DEVELOPING\n")
        self.assertEqual(r.returncode, 0, r.stderr)

    def test_floor_rs_exclusions_are_anchored(self):
        for line in ("fn g() { X(BINARY_VERSION, DEVELOPING, y) }", "let a = not_assert(DEVELOPING);"):
            with self.subTest(line=line):
                r, _ = self.run_script(REGISTRY_OK, FLOOR_OK + line + "\n")
                self.assertEqual(r.returncode, 1, r.stderr)

    def test_strings_and_block_comments_fail_closed(self):
        # Not parsed: a mention in a string or block comment blocks the script
        # (early feedback only; check-floors.py and the manifest test decide).
        for line in ('X => "DEVELOPING",', "/* DEVELOPING */"):
            with self.subTest(line=line):
                r, _ = self.run_script(REGISTRY_OK + line + "\n")
                self.assertEqual(r.returncode, 1, r.stderr)


if __name__ == "__main__":
    unittest.main()
