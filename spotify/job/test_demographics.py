import datetime as dt
import unittest
from unittest.mock import MagicMock

from spotifygraphqlconnector import GraphQLResponseError

from job.demographics import (
    AGE_KEYS,
    analytics_value,
    empty_aggregate,
    fetch_episode_aggregate,
    fetch_show_aggregate,
    to_aggregate,
)

DAY = dt.datetime(2026, 12, 27)  # noqa: DTZ001


def gender_breakdown(male, female, total=None):
    return {
        "total": male + female if total is None else total,
        "counts": [
            {"gender": "MALE", "count": male},
            {"gender": "FEMALE", "count": female},
            {"gender": "NON_BINARY", "count": 0},
            {"gender": "NOT_SPECIFIED", "count": 0},
        ],
    }


# Shape of `analyticsValue.analyticsValue` as returned by getShowPlaysByAge
AGE_RESULT = {
    "totalValue": 46,
    "ageBreakdown": [
        {"ageBracket": "28-34", "genderBreakdown": gender_breakdown(20, 6)},
        {"ageBracket": "35-44", "genderBreakdown": gender_breakdown(10, 4)},
        {"ageBracket": "60+", "genderBreakdown": gender_breakdown(1, 0)},
        {"ageBracket": "unknown", "genderBreakdown": gender_breakdown(3, 2)},
    ],
}


def wrap(*path, value):
    """Build a GraphQL response with `value` at path.analyticsValue.analyticsValue"""
    node = {"analyticsValue": {"analyticsValue": value}}
    for key in reversed(path):
        node = {key: node}
    return node


class TestEmptyAggregate(unittest.TestCase):
    def test_has_all_legacy_age_buckets_with_zero_counts(self):
        aggregate = empty_aggregate(DAY, DAY)

        self.assertEqual(aggregate["count"], 0)
        self.assertEqual(aggregate["start"], "2026-12-27")
        self.assertEqual(aggregate["end"], "2026-12-27")
        self.assertEqual(aggregate["countryFacetedCounts"], {})
        self.assertEqual(set(aggregate["ageFacetedCounts"]), set(AGE_KEYS))
        for value in aggregate["ageFacetedCounts"].values():
            self.assertEqual(value, aggregate["genderedCounts"])


class TestAnalyticsValue(unittest.TestCase):
    def test_extracts_nested_value(self):
        data = wrap("showByShowUri", "showPlaysByAge", value=AGE_RESULT)
        self.assertEqual(
            analytics_value(data, "showByShowUri", "showPlaysByAge"), AGE_RESULT
        )

    def test_missing_path_returns_empty_dict(self):
        for data in ({}, {"showByShowUri": None}, None, {"coreEpisode": {}}):
            with self.subTest(data=data):
                self.assertEqual(
                    analytics_value(data, "showByShowUri", "showPlaysByAge"), {}
                )


class TestToAggregate(unittest.TestCase):
    def test_converts_age_brackets_and_sums_genders(self):
        aggregate = to_aggregate(AGE_RESULT, DAY, DAY)

        self.assertEqual(aggregate["count"], 46)
        self.assertEqual(
            aggregate["ageFacetedCounts"]["28-34"]["counts"],
            {"MALE": 20, "FEMALE": 6, "NON_BINARY": 0, "NOT_SPECIFIED": 0},
        )
        # "60+" is stored under the legacy "60-150" key
        self.assertEqual(aggregate["ageFacetedCounts"]["60-150"]["counts"]["MALE"], 1)
        self.assertNotIn("60+", aggregate["ageFacetedCounts"])
        # brackets without data keep zero counts
        self.assertEqual(
            aggregate["ageFacetedCounts"]["0-17"]["counts"],
            {"MALE": 0, "FEMALE": 0, "NON_BINARY": 0, "NOT_SPECIFIED": 0},
        )
        self.assertEqual(
            aggregate["genderedCounts"]["counts"],
            {"MALE": 34, "FEMALE": 12, "NON_BINARY": 0, "NOT_SPECIFIED": 0},
        )

    def test_prefers_gender_result_for_gender_totals(self):
        gender = {"totalValue": 50, "genderBreakdown": gender_breakdown(35, 15)}

        aggregate = to_aggregate(AGE_RESULT, DAY, DAY, gender=gender)

        self.assertEqual(aggregate["genderedCounts"]["counts"]["MALE"], 35)
        self.assertEqual(aggregate["genderedCounts"]["counts"]["FEMALE"], 15)

    def test_empty_result_is_zero_aggregate(self):
        self.assertEqual(
            to_aggregate({"totalValue": 0, "ageBreakdown": []}, DAY, DAY),
            empty_aggregate(DAY, DAY),
        )
        self.assertEqual(to_aggregate({}, DAY, DAY), empty_aggregate(DAY, DAY))

    def test_count_falls_back_to_gender_sum(self):
        age = {"ageBreakdown": AGE_RESULT["ageBreakdown"]}
        self.assertEqual(to_aggregate(age, DAY, DAY)["count"], 46)


class TestFetch(unittest.TestCase):
    def test_show_aggregate_requests_single_day(self):
        graphql = MagicMock()
        graphql.get_show_demographics_stats.return_value = {
            "showByShowUri": {
                **wrap("showPlaysByAge", value=AGE_RESULT),
                **wrap(
                    "showPlaysByGender",
                    value={"genderBreakdown": gender_breakdown(30, 16)},
                ),
            }
        }

        aggregate = fetch_show_aggregate(graphql, "spotify:show:abc", DAY)

        graphql.get_show_demographics_stats.assert_called_once_with(
            "spotify:show:abc", start_date="2026-12-27", end_date="2026-12-27"
        )
        self.assertEqual(aggregate["count"], 46)
        self.assertEqual(aggregate["genderedCounts"]["counts"]["MALE"], 30)

    def test_episode_aggregate_uses_age_query_only(self):
        graphql = MagicMock()
        graphql.get_episode_demographics_stats.return_value = {
            "coreEpisode": wrap("episodePlaysByAge", value=AGE_RESULT)
        }

        aggregate = fetch_episode_aggregate(graphql, "ep1", DAY)

        graphql.get_episode_demographics_stats.assert_called_once_with(
            "spotify:episode:ep1",
            start_date="2026-12-27",
            end_date="2026-12-27",
            include_gender=False,
        )
        self.assertEqual(aggregate["count"], 46)
        self.assertEqual(aggregate["genderedCounts"]["counts"]["MALE"], 34)

    def test_graphql_errors_skip_the_request(self):
        graphql = MagicMock()
        graphql.get_show_demographics_stats.side_effect = GraphQLResponseError(
            "getShowPlaysByAge", [{"message": "boom"}]
        )
        graphql.get_episode_demographics_stats.side_effect = GraphQLResponseError(
            "getEpisodePlaysByAge", [{"message": "boom"}]
        )

        self.assertIsNone(fetch_show_aggregate(graphql, "spotify:show:abc", DAY))
        self.assertIsNone(fetch_episode_aggregate(graphql, "ep1", DAY))


if __name__ == "__main__":
    unittest.main()
