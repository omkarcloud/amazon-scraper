"""The date helpers: what each variant promises."""
from scraper_utils import dates as D


def test_iso_day_reads_only_an_iso_prefix():
    assert D.iso_day("2026-04-07T17:12:35Z") == "2026-04-07" and D.iso_day(" 2026-04-07 ") == "2026-04-07"
    assert D.iso_day("April 7, 2026") is None and D.iso_day("04/07/2026") is None and D.iso_day(20260407) is None


def test_iso_date_reads_long_and_slash_dates_month_first():
    assert D.iso_date("21 Sep 2026") == "2026-09-21" and D.iso_date("September 22, 2026") == "2026-09-22"
    assert D.iso_date("03/04/2026") == "2026-03-04" and D.iso_date("31/12/2026") == "2026-12-31"
    assert D.iso_date("2026-09-22T10:00:00") == "2026-09-22" and D.iso_date("soon") is None and D.iso_date(None) is None


def test_iso_datetime_keeps_the_clock_as_written():
    assert D.iso_datetime("2026-09-18T04:30:49.433Z") == "2026-09-18T04:30:49Z"
    assert D.iso_datetime("2026-09-18T04:30:49+05:30") == "2026-09-18T04:30:49Z"
    assert D.iso_datetime({"dateTimeUtc": "2026-09-18T04:30:49Z"}) == "2026-09-18T04:30:49Z"
    assert D.iso_datetime("2026-09-18") == "2026-09-18" and D.iso_datetime("") is None


def test_iso_utc_converts_to_utc():
    assert D.iso_utc("2026-10-05T20:47:24.561+11:00") == "2026-10-05T09:47:24Z"
    assert D.iso_utc("2026-10-05T20:47:24Z") == "2026-10-05T20:47:24Z" and D.iso_utc("2026-10-05T20:47:24") == "2026-10-05T20:47:24Z"
    assert D.iso_utc("nope") is None and D.iso_utc(None) is None and D.iso_utc(5) is None


def test_epoch_utc():
    assert D.epoch_utc(1772600767) == "2026-03-04T05:06:07Z" and D.epoch_utc("1772600767") == "2026-03-04T05:06:07Z"
    assert D.epoch_utc(0) is None and D.epoch_utc(None) is None and D.epoch_utc(10 ** 20) is None


def test_wall_clock_utc_reads_a_clock_in_its_zone():
    assert D.wall_clock_utc("2026-11-20 12:04:22", "Europe/Paris") == "2026-11-20T11:04:22Z"      # winter, UTC+1
    assert D.wall_clock_utc("2026-07-01 12:04:22", "Europe/Paris") == "2026-07-01T10:04:22Z"      # summer, UTC+2
    assert D.wall_clock_utc("2026-11-20T12:04:22+05:30", "Europe/Paris") == "2026-11-20T06:34:22Z"
    assert D.wall_clock_utc("soon", "Europe/Paris") is None and D.wall_clock_utc(None, "Europe/Paris") is None
    assert D.wall_clock_utc("2026-11-20 12:04:22", "Mars/Olympus") is None


def test_zone_date_is_the_day_in_that_zone():
    assert D.zone_date("2026-11-25T23:00:00Z", "Europe/Berlin") == "2026-11-26"       # winter: midnight in Berlin
    assert D.zone_date("2026-07-01T22:00:00Z", "Europe/Berlin") == "2026-07-02"       # summer: midnight in Berlin
    assert D.zone_date("2026-11-25T12:00:00", "Europe/Berlin") == "2026-11-25"        # no offset = UTC
    assert D.zone_date("2026-11-25T23:30:00+01:00", "Europe/Berlin") == "2026-11-25"
    assert D.zone_date("soon", "Europe/Berlin") is None and D.zone_date(None, "Europe/Berlin") is None
    assert D.zone_date("2026-11-25T23:00:00Z", "Mars/Olympus") is None


def test_day_first_date_reads_the_day_before_the_month():
    assert D.day_first_date("03/04/2026") == "2026-04-03" and D.day_first_date("22/11/2026") == "2026-11-22"
    assert D.day_first_date("22.11.2026") == "2026-11-22" and D.day_first_date("1-2-2026") == "2026-02-01"
    assert D.day_first_date("2026-11-22T00:00:01.000Z") == "2026-11-22" and D.day_first_date(" 01/01/2015 ") == "2015-01-01"
    assert D.day_first_date("31/02/2026") is None and D.day_first_date("11/22/2026") is None      # no such day, no month 22
    assert D.day_first_date("03/04/26") is None and D.day_first_date("soon") is None
    assert D.day_first_date(None) is None and D.day_first_date(20260403) is None


def test_dutch_date_reads_a_date_written_out_in_dutch():
    assert D.dutch_date("30 oktober 2026") == "2026-10-30" and D.dutch_date("6 Mei 2026") == "2026-05-06"
    assert D.dutch_date("1 mrt. 2026") == "2026-03-01" and D.dutch_date("maandag 5 januari 2026") == "2026-01-05"
    assert D.dutch_date("Geschreven op 9 oktober 2026") == "2026-10-09"
    assert D.dutch_date("2026-11-22T00:00:01") == "2026-11-22"
    assert D.dutch_date("October 30, 2026") is None and D.dutch_date("oktober 2026") is None
    assert D.dutch_date("31 februari 2026") is None and D.dutch_date("30 smarch 2026") is None
    assert D.dutch_date(None) is None and D.dutch_date(20261030) is None


def test_french_date_reads_a_date_written_out_in_french():
    assert D.french_date("18 novembre 2026") == "2026-11-18" and D.french_date("1er août 2024") == "2024-08-01"
    assert D.french_date("Le 4 févr. 2020") == "2020-02-04" and D.french_date("26 SEPTEMBRE 1987") == "1987-09-26"
    assert D.french_date("Posté le 3 janvier 2026") == "2026-01-03" and D.french_date("7 decembre 2018") == "2018-12-07"
    assert D.french_date("Expérience prouvée le 18 novembre 2026 avec justificatif") == "2026-11-18"
    assert D.french_date("2026-11-22T00:00:01") == "2026-11-22"
    assert D.french_date("November 18, 2026") is None and D.french_date("novembre 2026") is None
    assert D.french_date("31 février 2026") is None and D.french_date("30 smarch 2026") is None
    assert D.french_date(None) is None and D.french_date(20261118) is None


def test_year_month_reads_a_month_and_a_year():
    assert D.year_month("February 2022") == "2022-02" and D.year_month("Oct 2025") == "2025-10"
    assert D.year_month("Sept. 2019") == "2019-09" and D.year_month("DEC 2016") == "2016-12" and D.year_month("May 2024") == "2024-05"
    assert D.year_month(2025) == "2025" and D.year_month("2025") == "2025" and D.year_month("2025-03-17T10:00:00Z") == "2025-03"
    assert D.year_month("14+ years") is None and D.year_month("2022 February") is None and D.year_month("Smarch 2026") is None
    assert D.year_month("Marchy 2026") is None and D.year_month("20251") is None
    assert D.year_month(None) is None and D.year_month("") is None and D.year_month(True) is None
