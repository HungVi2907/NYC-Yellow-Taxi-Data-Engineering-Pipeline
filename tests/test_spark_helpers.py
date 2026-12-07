import unittest
from unittest.mock import patch

from src.utils.spark_helpers import find_java_home


class FindJavaHomeTests(unittest.TestCase):
    @patch("src.utils.spark_helpers.os.path.isdir")
    @patch("src.utils.spark_helpers.shutil.which")
    def test_finds_java_home_from_java_on_path(self, mock_which, mock_isdir):
        mock_which.return_value = r"C:\Program Files\Microsoft\jdk-21\bin\java.exe"
        mock_isdir.side_effect = lambda path: path.endswith("jdk-21")

        self.assertEqual(
            find_java_home(),
            r"C:\Program Files\Microsoft\jdk-21",
        )


if __name__ == "__main__":
    unittest.main()
