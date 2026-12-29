"""
Audience demographics (age and gender) for the Open Podcast `aggregate` endpoint.

Spotify stopped serving demographics from the REST endpoint
``/podcasters/v0/{shows,episodes}/<id>/aggregate``; it answers every request
with ``500 java.lang.NullPointerException``. The Spotify for Creators UI now
loads the same data from the Creators GraphQL API (``getShowPlaysByAge``,
``getEpisodePlaysByAge``, ...). This module fetches it from there and converts
it into the legacy ``aggregate`` payload the Open Podcast API stores.
"""

import datetime as dt

import requests
from loguru import logger
from spotifygraphqlconnector import (
    AuthenticationError,
    CredentialsExpired,
    GraphQLResponseError,
    MaxRetriesException,
    SpotifyGraphQLConnector,
)

GENDER_KEYS = ("FEMALE", "MALE", "NON_BINARY", "NOT_SPECIFIED")
AGE_KEYS = ("28-34", "0-17", "45-59", "60-150", "23-27", "18-22", "35-44", "unknown")

# GraphQL bracket names that differ from the legacy REST keys
AGE_BRACKET_ALIASES = {"60+": "60-150"}

# Errors after which a single demographics request is skipped instead of
# stopping the worker thread (which would block the job until it times out)
GRAPHQL_ERRORS = (
    AuthenticationError,
    CredentialsExpired,
    GraphQLResponseError,
    MaxRetriesException,
    requests.exceptions.RequestException,
)


def _zero_gender_counts():
    return {gender: 0 for gender in GENDER_KEYS}


def empty_aggregate(start, end):
    return {
        "count": 0,
        "start": start.strftime("%Y-%m-%d"),
        "end": end.strftime("%Y-%m-%d"),
        "ageFacetedCounts": {
            age: {"counts": _zero_gender_counts()} for age in AGE_KEYS
        },
        "countryFacetedCounts": {},
        "genderedCounts": {"counts": _zero_gender_counts()},
    }


def analytics_value(graphql_data, *path_keys):
    """
    Walk into a GraphQL response and return the innermost
    ``analyticsValue.analyticsValue`` dict (empty dict if missing).
    """
    node = graphql_data
    for key in (*path_keys, "analyticsValue", "analyticsValue"):
        if not isinstance(node, dict):
            return {}
        node = node.get(key)
    return node if isinstance(node, dict) else {}


def _gender_counts(gender_breakdown):
    """
    ``{"counts": [{"gender": "MALE", "count": 3}, ...]}`` -> ``{"MALE": 3, ...}``
    """
    counts = _zero_gender_counts()
    if not isinstance(gender_breakdown, dict):
        return counts
    for entry in gender_breakdown.get("counts") or []:
        if not isinstance(entry, dict):
            continue
        gender = entry.get("gender")
        if gender in counts:
            counts[gender] = entry.get("count") or 0
    return counts


def to_aggregate(age, start, end, gender=None):
    """
    Convert the ``analyticsValue`` of a ``get*PlaysByAge`` result (and
    optionally a ``get*PlaysByGender`` result) into the legacy ``aggregate``
    payload.

    Without a gender result, the gender totals are the sum of the per-gender
    counts over all age brackets. An empty result (no plays in the range)
    becomes a zero aggregate, as the REST endpoint's "no data" case did.
    """
    aggregate = empty_aggregate(start, end)

    for bracket in age.get("ageBreakdown") or []:
        if not isinstance(bracket, dict) or not bracket.get("ageBracket"):
            continue
        name = AGE_BRACKET_ALIASES.get(bracket["ageBracket"], bracket["ageBracket"])
        aggregate["ageFacetedCounts"][name] = {
            "counts": _gender_counts(bracket.get("genderBreakdown"))
        }

    if gender and gender.get("genderBreakdown"):
        gendered = _gender_counts(gender["genderBreakdown"])
    else:
        gendered = _zero_gender_counts()
        for facet in aggregate["ageFacetedCounts"].values():
            for key, value in facet["counts"].items():
                gendered[key] += value
    aggregate["genderedCounts"] = {"counts": gendered}

    total = age.get("totalValue")
    aggregate["count"] = total if isinstance(total, int) else sum(gendered.values())
    return aggregate


def _day(date: dt.datetime) -> str:
    return date.strftime("%Y-%m-%d")


def fetch_show_aggregate(
    graphql: SpotifyGraphQLConnector, show_uri: str, date: dt.datetime
):
    """Demographics of the whole show for one day, as legacy ``aggregate``."""
    try:
        data = graphql.get_show_demographics_stats(
            show_uri, start_date=_day(date), end_date=_day(date)
        )
    except GRAPHQL_ERRORS as e:
        logger.error(f"Show demographics for {_day(date)} failed: {e}")
        return None
    return to_aggregate(
        analytics_value(data, "showByShowUri", "showPlaysByAge"),
        date,
        date,
        gender=analytics_value(data, "showByShowUri", "showPlaysByGender"),
    )


def fetch_episode_aggregate(
    graphql: SpotifyGraphQLConnector, episode_id: str, date: dt.datetime
):
    """Demographics of one episode for one day, as legacy ``aggregate``."""
    try:
        # The age result already carries per-gender counts, so skip the
        # separate gender query: one request per episode and day, as before.
        data = graphql.get_episode_demographics_stats(
            f"spotify:episode:{episode_id}",
            start_date=_day(date),
            end_date=_day(date),
            include_gender=False,
        )
    except GRAPHQL_ERRORS as e:
        logger.error(
            f"Episode demographics for {episode_id} on {_day(date)} failed: {e}"
        )
        return None
    return to_aggregate(
        analytics_value(data, "coreEpisode", "episodePlaysByAge"), date, date
    )
