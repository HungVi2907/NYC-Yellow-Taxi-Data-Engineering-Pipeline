import unittest

from src.ingestion.download_nyc_taxi import resolve_download_years


class ResolveDownloadYearsTests(unittest.TestCase):
    def test_uses_year_range_from_pipeline_config(self):
        config = {
            "source": {
                "default_start_year": 2030,
                "default_end_year": 2032,
            }
        }

        years = resolve_download_years(config)

        self.assertEqual(years, [2030, 2031, 2032])

    def test_cli_years_override_configured_range(self):
        config = {
            "source": {
                "default_start_year": 2030,
                "default_end_year": 2032,
            }
        }

        years = resolve_download_years(config, start_year=2025, end_year=2025)

        self.assertEqual(years, [2025])


if __name__ == "__main__":
    unittest.main()
