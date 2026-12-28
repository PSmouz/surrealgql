//! The session `TimeZone`, as far as the text of a `timestamptz` is concerned.
//!
//! PostgreSQL prints a `timestamptz` as the wall-clock time of the session zone followed by that
//! zone's offset from UTC at that instant, and reads a `timestamptz` text that carries no offset
//! as a time of that zone. A [`Zone`] is either
//!
//! * a zone of the IANA time zone database, named as `Asia/Tokyo` or `America/New_York` (matched
//!   without regard to case, kept in the database's spelling), whose offset depends on the instant:
//!   daylight saving time, and the local mean time the zone kept before it adopted a standard one;
//!   or
//! * a fixed offset from UTC: a number of hours (`SET TIME ZONE '-10'`, kept as the POSIX spelling
//!   `<-10>+10` that `SHOW TimeZone` prints) or a POSIX specification that has no daylight saving
//!   rule (`UTC+5`, `<+03>-3`).
//!
//! A POSIX specification with a daylight saving rule (`ABC5DEF,M3.2.0,M11.1.0`) is refused with
//! `0A000`, since this listener cannot compute it; the database names that spell one (`EST5EDT`,
//! `PST8PDT`) are zones like any other. Any other setting is refused with `22023`, and the zone the
//! session had is kept.
//!
//! The database is the release that `chrono-tz` carries, so a zone has the offsets of that release:
//! a rule that a later release changed is the old one, and a zone that the release merged into
//! another (`Europe/Amsterdam` into `Europe/Brussels`) has the other's history before 1970, where
//! PostgreSQL built with the full data has its own. The tables hold the transitions of a zone whose
//! rules continue up to the end of 2099, and [`Zone::offset_at`] reads an instant after that from
//! the same rules, as PostgreSQL reads it from the rule that ends the zone's file.

use std::ops::Range;

use chrono::{Datelike, NaiveDate, NaiveDateTime, NaiveTime, Offset, TimeDelta, TimeZone as _};
use chrono_tz::{TZ_VARIANTS, Tz};

use crate::error::PgError;

/// Seconds in the longest offset a setting can name: 168 hours (a week) is out of range, as in
/// PostgreSQL.
const OFFSET_LIMIT: i64 = 168 * 3600;

/// The first year the database's transition tables do not reach.
const TABLES_END_YEAR: i32 = 2100;

/// Twenty-eight consecutive years with no century year in them: however a year falls on the week,
/// one of these starts on the same weekday and is a leap year or not as it is.
const TWIN_YEARS: Range<i32> = 2037..2065;

/// A fixed offset east of UTC, in seconds. Its magnitude is below [`OFFSET_LIMIT`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct ZoneOffset(i32);

impl ZoneOffset {
	pub(crate) const UTC: Self = Self(0);

	/// The offset east of UTC, in seconds.
	pub(crate) fn seconds(self) -> i64 {
		i64::from(self.0)
	}

	/// The offset as PostgreSQL prints it after the time of a `timestamptz`: a sign and the hours,
	/// then the minutes, then the seconds, each only when it or a later one is not zero (`+00`,
	/// `-10`, `+05:30`, `+05:00:29`).
	pub(crate) fn write_suffix(self, out: &mut Vec<u8>) {
		out.push(if self.0 < 0 {
			b'-'
		} else {
			b'+'
		});
		out.extend_from_slice(clock(i64::from(self.0).abs()).as_bytes());
	}
}

/// The session time zone: the clocks that the text of a `timestamptz` is read and written in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Zone {
	/// A zone that is the same offset from UTC at every instant.
	Fixed(ZoneOffset),
	/// A zone of the time zone database.
	Named(Tz),
}

impl Zone {
	pub(crate) const UTC: Self = Self::Fixed(ZoneOffset::UTC);

	/// The offset in force in this zone at the instant `utc`.
	pub(crate) fn offset_at(self, utc: NaiveDateTime) -> ZoneOffset {
		match self {
			Self::Fixed(offset) => offset,
			Self::Named(tz) => named_offset_at(tz, utc),
		}
	}

	/// The clocks of this zone at the instant `utc` and the offset they are ahead of UTC by, or
	/// `None` if they fall outside the supported years.
	pub(crate) fn local_of(self, utc: NaiveDateTime) -> Option<(NaiveDateTime, ZoneOffset)> {
		let offset = self.offset_at(utc);
		let local = utc.checked_add_signed(TimeDelta::try_seconds(offset.seconds())?)?;
		Some((local, offset))
	}

	/// The instant at which the clocks of this zone show `local`, or `None` if it falls outside the
	/// supported years. A time that the clocks show twice, when they are turned back, is the later
	/// of its two instants; a time that they skip, when they are turned forward, is read with the
	/// offset in force before the change: both as PostgreSQL reads them.
	pub(crate) fn utc_of(self, local: NaiveDateTime) -> Option<NaiveDateTime> {
		let shift = |offset: ZoneOffset| {
			TimeDelta::try_seconds(offset.seconds()).and_then(|by| local.checked_sub_signed(by))
		};
		let Self::Named(_) = self else {
			return shift(self.offset_at(local));
		};
		// The offsets in force a day before and a day after `local`, read as if it were UTC.
		let day = TimeDelta::try_days(1)?;
		let before = self.offset_at(local.checked_sub_signed(day)?);
		let after = self.offset_at(local.checked_add_signed(day)?);
		let by_before = shift(before)?;
		if before == after {
			return Some(by_before);
		}
		let by_after = shift(after)?;
		Some(match (self.offset_at(by_before) == before, self.offset_at(by_after) == after) {
			(true, false) => by_before,
			(false, true) => by_after,
			_ => by_before.max(by_after),
		})
	}
}

/// The offset of the zone `tz` at the instant `utc`.
fn named_offset_at(tz: Tz, utc: NaiveDateTime) -> ZoneOffset {
	let at = |instant: NaiveDateTime| {
		ZoneOffset(tz.offset_from_utc_datetime(&instant).fix().local_minus_utc())
	};
	if utc.year() < TABLES_END_YEAR || !observes_daylight_saving(tz) {
		return at(utc);
	}
	at(twin_instant(utc).unwrap_or(utc))
}

/// Whether the rules of `tz` still change its offset where the database's tables end.
fn observes_daylight_saving(tz: Tz) -> bool {
	let offset = |month| {
		NaiveDate::from_ymd_opt(TABLES_END_YEAR - 1, month, 15)
			.and_then(|day| day.and_hms_opt(12, 0, 0))
			.map(|instant| tz.offset_from_utc_datetime(&instant).fix())
	};
	offset(1) != offset(7)
}

/// The instant of a year of [`TWIN_YEARS`] that is as far from the start of its year as `utc` is
/// from the start of its own, and whose year starts on the same weekday and is a leap year or not
/// as that one is: the rules of a zone that repeat from year to year act at the same instants of
/// both.
fn twin_instant(utc: NaiveDateTime) -> Option<NaiveDateTime> {
	let new_year = |year| NaiveDate::from_ymd_opt(year, 1, 1);
	let first = new_year(utc.year())?;
	let twin = TWIN_YEARS.filter_map(new_year).find(|candidate| {
		candidate.leap_year() == first.leap_year() && candidate.weekday() == first.weekday()
	})?;
	Some(twin.and_time(NaiveTime::MIN) + (utc - first.and_time(NaiveTime::MIN)))
}

/// `HH`, `HH:MM` or `HH:MM:SS` for a non-negative number of seconds, ending at the last field that
/// is not zero (the hours are always written, with two digits or more).
fn clock(seconds: i64) -> String {
	let (hours, minutes, seconds) = (seconds / 3600, seconds % 3600 / 60, seconds % 60);
	if seconds != 0 {
		format!("{hours:02}:{minutes:02}:{seconds:02}")
	} else if minutes != 0 {
		format!("{hours:02}:{minutes:02}")
	} else {
		format!("{hours:02}")
	}
}

/// The zone that a kept `TimeZone` setting, as [`canonical`] returns it, names.
pub(crate) fn zone_of(setting: &str) -> Option<Zone> {
	// The zone of a session that never set one, which needs no table.
	if setting == "UTC" {
		return Some(Zone::UTC);
	}
	if let Ok(tz) = setting.parse::<Tz>() {
		return Some(Zone::Named(tz));
	}
	match posix(setting) {
		Posix::Fixed {
			offset,
			..
		} => Some(Zone::Fixed(offset)),
		Posix::WithRule | Posix::Invalid => None,
	}
}

/// The zone of the database that `name` spells, matched without regard to case.
fn database_zone(name: &str) -> Option<Tz> {
	name.parse::<Tz>()
		.ok()
		.or_else(|| TZ_VARIANTS.iter().copied().find(|tz| tz.name().eq_ignore_ascii_case(name)))
}

/// What a POSIX time zone specification `name[+-]hh[:mm[:ss]][rest]` is to this listener.
#[derive(Debug, PartialEq, Eq)]
enum Posix {
	/// A name and an offset and nothing else: the same offset from UTC at every instant.
	Fixed {
		offset: ZoneOffset,
		/// Whether the offset has a seconds field.
		seconds: bool,
	},
	/// A name and an offset, then the name of a daylight saving zone, which may carry a rule.
	WithRule,
	/// Not a specification.
	Invalid,
}

/// Reads a POSIX time zone specification. The name is letters, or any text between `<` and `>`.
/// POSIX counts the offset west of UTC, so `<-10>+10` is ten hours behind UTC and `<+05:30>-05:30`
/// is five and a half hours ahead of it; a missing sign is a plus.
fn posix(spec: &str) -> Posix {
	let rest = if let Some(rest) = spec.strip_prefix('<') {
		match rest.split_once('>') {
			Some((name, rest)) if !name.is_empty() => rest,
			_ => return Posix::Invalid,
		}
	} else {
		let name = spec.bytes().take_while(u8::is_ascii_alphabetic).count();
		if name == 0 {
			return Posix::Invalid;
		}
		&spec[name..]
	};
	let (west_sign, rest) = match rest.as_bytes().first() {
		Some(b'+') => (1, &rest[1..]),
		Some(b'-') => (-1, &rest[1..]),
		_ => (1, rest),
	};
	let end = rest.find(|c: char| !c.is_ascii_digit() && c != ':').unwrap_or(rest.len());
	let (offset, rest) = rest.split_at(end);
	let mut fields = offset.split(':');
	let mut seconds = 0;
	let mut written = 0;
	for unit in [3600, 60, 1] {
		let Some(field) = fields.next() else {
			break;
		};
		// The hours take up to three digits and are below 168; the others two and are below 60.
		let (digits, limit) = if written == 0 {
			(3, 167)
		} else {
			(2, 59)
		};
		match field.parse::<u16>() {
			Ok(value) if !field.is_empty() && field.len() <= digits && value <= limit => {
				seconds += i64::from(value) * unit;
			}
			_ => return Posix::Invalid,
		}
		written += 1;
	}
	if fields.next().is_some() {
		return Posix::Invalid;
	}
	if !rest.is_empty() {
		return if rest.starts_with(|c: char| c.is_ascii_alphabetic() || c == '<') {
			Posix::WithRule
		} else {
			Posix::Invalid
		};
	}
	match i32::try_from(-west_sign * seconds) {
		Ok(seconds) => Posix::Fixed {
			offset: ZoneOffset(seconds),
			seconds: written == 3,
		},
		Err(_) => Posix::Invalid,
	}
}

/// The value kept for `SET TIME ZONE value`, as `SHOW TimeZone` prints it, or the error that
/// PostgreSQL refuses the value with.
///
/// * A number of hours (SQL counts them east of UTC, so `-10` is ten hours behind) becomes the
///   POSIX spelling of its offset, `<-10>+10`, with the fraction cut to whole seconds. A week or
///   more is out of range.
/// * The name of a zone of the database, in any case, is kept in the database's spelling: `utc` is
///   `UTC`, `asia/tokyo` is `Asia/Tokyo`.
/// * A POSIX specification with no daylight saving rule is kept in capitals (`abc+5` is `ABC+5`).
///   One with a seconds field is refused as PostgreSQL refuses it, as a zone with leap seconds.
/// * A POSIX specification with a daylight saving rule is refused, since it cannot be computed.
pub(crate) fn canonical(value: &str) -> Result<String, PgError> {
	if let Ok(hours) = value.parse::<f64>() {
		return hours_zone(value, hours);
	}
	if let Some(tz) = database_zone(value) {
		return Ok(tz.name().to_string());
	}
	let spec = value.to_ascii_uppercase();
	match posix(&spec) {
		Posix::Fixed {
			seconds: true,
			..
		} => Err(PgError::invalid_parameter_value(format!(
			"time zone \"{value}\" appears to use leap seconds"
		))
		.with_detail("PostgreSQL does not support leap seconds.")),
		Posix::Fixed {
			..
		} => Ok(spec),
		Posix::WithRule => Err(PgError::feature_not_supported(format!(
			"time zone \"{value}\" has a daylight saving rule, which is not supported"
		))),
		Posix::Invalid => Err(invalid_zone(value)),
	}
}

/// The refusal of a setting that names no zone.
fn invalid_zone(value: &str) -> PgError {
	PgError::invalid_parameter_value(format!(
		"invalid value for parameter \"TimeZone\": \"{value}\""
	))
}

/// The POSIX spelling of a number of hours east of UTC, `<-10>+10`.
fn hours_zone(value: &str, hours: f64) -> Result<String, PgError> {
	// PostgreSQL reads a `NaN` as no offset.
	let hours = if hours.is_nan() {
		0.0
	} else {
		hours
	};
	let seconds = (hours * 3600.0).trunc();
	if seconds.abs() >= OFFSET_LIMIT as f64 {
		return Err(invalid_zone(value).with_detail("UTC timezone offset is out of range."));
	}
	let seconds = seconds as i64;
	let (east, west) = if seconds < 0 {
		('-', '+')
	} else {
		('+', '-')
	};
	let span = clock(seconds.abs());
	Ok(format!("<{east}{span}>{west}{span}"))
}

#[cfg(test)]
mod tests {
	use super::*;

	fn suffix(seconds: i32) -> String {
		let mut out = Vec::new();
		ZoneOffset(seconds).write_suffix(&mut out);
		String::from_utf8(out).unwrap()
	}

	fn instant(text: &str) -> NaiveDateTime {
		NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S").expect(text)
	}

	fn named(name: &str) -> Zone {
		Zone::Named(name.parse().expect(name))
	}

	/// The offset of `zone` at the UTC instant `utc`, as PostgreSQL prints it.
	fn offset_text(zone: &str, utc: &str) -> String {
		let mut out = Vec::new();
		named(zone).offset_at(instant(utc)).write_suffix(&mut out);
		String::from_utf8(out).unwrap()
	}

	#[test]
	fn an_offset_is_written_to_the_last_field_that_is_not_zero() {
		for (seconds, text) in [
			(0, "+00"),
			(-10 * 3600, "-10"),
			(5 * 3600 + 1800, "+05:30"),
			(5 * 3600 + 29, "+05:00:29"),
			(-(3600 + 59), "-01:00:59"),
			(167 * 3600 + 3599, "+167:59:59"),
			(25 * 3600, "+25"),
		] {
			assert_eq!(suffix(seconds), text, "{seconds}");
		}
	}

	#[test]
	fn a_number_of_hours_is_kept_as_the_posix_zone_postgresql_shows() {
		for (value, kept) in [
			("-10", "<-10>+10"),
			("10", "<+10>-10"),
			("+7", "<+07>-07"),
			("+5.5", "<+05:30>-05:30"),
			("-1.5", "<-01:30>+01:30"),
			("0", "<+00>-00"),
			("-0", "<+00>-00"),
			("0.0000001", "<+00>-00"),
			(".5", "<+00:30>-00:30"),
			("5.", "<+05>-05"),
			("1e1", "<+10>-10"),
			("1.5e1", "<+15>-15"),
			("5.0083333333", "<+05:00:29>-05:00:29"),
			("12.99999", "<+12:59:59>-12:59:59"),
			("-0.5", "<-00:30>+00:30"),
			("100", "<+100>-100"),
			("167.99999999", "<+167:59:59>-167:59:59"),
			("-167.99999", "<-167:59:59>+167:59:59"),
			("nan", "<+00>-00"),
			("NaN", "<+00>-00"),
		] {
			assert_eq!(canonical(value).unwrap(), kept, "{value}");
		}
	}

	#[test]
	fn a_number_of_hours_of_a_week_or_more_is_refused() {
		for value in [
			"168",
			"-168",
			"1000",
			"1e6",
			"100000",
			"1e400",
			"99999999999999999999",
			"inf",
			"-inf",
			"infinity",
		] {
			let error = canonical(value).unwrap_err();
			assert_eq!(error.code, "22023", "{value}");
			assert_eq!(
				error.message,
				format!("invalid value for parameter \"TimeZone\": \"{value}\"")
			);
			assert_eq!(error.detail(), Some("UTC timezone offset is out of range."));
		}
	}

	#[test]
	fn a_database_zone_is_kept_in_the_spelling_of_the_database() {
		for (value, kept) in [
			("UTC", "UTC"),
			("utc", "UTC"),
			("gmt", "GMT"),
			("etc/utc", "Etc/UTC"),
			("Etc/GMT", "Etc/GMT"),
			("Asia/Tokyo", "Asia/Tokyo"),
			("asia/tokyo", "Asia/Tokyo"),
			("ASIA/TOKYO", "Asia/Tokyo"),
			("America/New_york", "America/New_York"),
			("EUROPE/LONDON", "Europe/London"),
			("asia/ho_chi_minh", "Asia/Ho_Chi_Minh"),
			("america/argentina/buenos_aires", "America/Argentina/Buenos_Aires"),
			("etc/gmt-5", "Etc/GMT-5"),
			("Europe/Kyiv", "Europe/Kyiv"),
			("est5edt", "EST5EDT"),
			("CST6CDT", "CST6CDT"),
			("gmt0", "GMT0"),
		] {
			assert_eq!(canonical(value).unwrap(), kept, "{value}");
		}
	}

	#[test]
	fn a_posix_zone_with_no_rule_is_kept_in_capitals() {
		for (value, kept) in [
			("UTC+5", "UTC+5"),
			("utc-5", "UTC-5"),
			("GMT+5", "GMT+5"),
			("GMT-5:30", "GMT-5:30"),
			("abc5", "ABC5"),
			("ABC+5", "ABC+5"),
			("ABC5:30", "ABC5:30"),
			("ABC5:3", "ABC5:3"),
			("ABC25", "ABC25"),
			("ABC167", "ABC167"),
			("A5", "A5"),
			("<ABC>5", "<ABC>5"),
			("<abc>5", "<ABC>5"),
			("<+03>-3", "<+03>-3"),
			("<-10>+10", "<-10>+10"),
		] {
			assert_eq!(canonical(value).unwrap(), kept, "{value}");
		}
	}

	#[test]
	fn a_posix_zone_with_a_seconds_field_is_refused_as_one_with_leap_seconds() {
		for value in ["ABC-5:30:15", "<+05:00:29>-05:00:29", "ABC-167:59:59"] {
			let error = canonical(value).unwrap_err();
			assert_eq!(error.code, "22023", "{value}");
			assert_eq!(error.message, format!("time zone \"{value}\" appears to use leap seconds"));
			assert_eq!(error.detail(), Some("PostgreSQL does not support leap seconds."));
		}
	}

	#[test]
	fn a_posix_zone_with_a_daylight_saving_rule_is_refused_as_not_supported() {
		for value in [
			"ABC5DEF",
			"abc5def4",
			"ABC5DEF4,M3.2.0,M11.1.0",
			"PST8PDT,M3.2.0,M11.1.0",
			"XYZ5ABC,J60,J300",
			"<+03>-3<+04>",
		] {
			let error = canonical(value).unwrap_err();
			assert_eq!(error.code, "0A000", "{value}");
			assert_eq!(
				error.message,
				format!("time zone \"{value}\" has a daylight saving rule, which is not supported")
			);
		}
	}

	#[test]
	fn a_value_that_names_no_zone_is_refused() {
		for value in [
			"Foo/Bar",
			"Asia/Tokio",
			"",
			"T",
			"ABC",
			"Z",
			"local",
			"America/New York",
			"America/New_York ",
			"  Asia/Tokyo  ",
			"+",
			"-",
			".",
			"5.5.5",
			"ABC168",
			"ABC5:60",
			"ABC+-5",
			"<ABC5",
			"<+03>",
			"<>5",
		] {
			let error = canonical(value).unwrap_err();
			assert_eq!(error.code, "22023", "{value}");
			assert_eq!(
				error.message,
				format!("invalid value for parameter \"TimeZone\": \"{value}\"")
			);
			assert_eq!(error.detail(), None, "{value}");
		}
	}

	#[test]
	fn the_zone_of_a_kept_setting_is_the_one_it_names() {
		let noon = instant("2024-01-01 12:00:00");
		for (setting, seconds) in [
			("UTC", Some(0)),
			("GMT", Some(0)),
			("Etc/UTC", Some(0)),
			("Asia/Tokyo", Some(9 * 3600)),
			("America/New_York", Some(-5 * 3600)),
			("EST5EDT", Some(-5 * 3600)),
			("<+00>-00", Some(0)),
			("<-10>+10", Some(-10 * 3600)),
			("<+10>-10", Some(10 * 3600)),
			("<+05:30>-05:30", Some(5 * 3600 + 1800)),
			("<-03>+03", Some(-3 * 3600)),
			("<+05:00:29>-05:00:29", Some(5 * 3600 + 29)),
			("<+167:59:59>-167:59:59", Some(167 * 3600 + 3599)),
			("<x>5", Some(-5 * 3600)),
			("<x>-5", Some(5 * 3600)),
			("UTC+5", Some(-5 * 3600)),
			("GMT-5:30", Some(5 * 3600 + 1800)),
			("ABC5:30", Some(-(5 * 3600 + 1800))),
			("<x>5EDT", None),
			("EST5EDT,M3.2.0,M11.1.0", None),
			("<x>", None),
			("<x>1:2:3:4", None),
			("<x>+", None),
			("<x>168", None),
			("-10", None),
			("Foo/Bar", None),
			("", None),
		] {
			let zone = zone_of(setting);
			assert_eq!(zone.map(|zone| zone.offset_at(noon).seconds()), seconds, "{setting}");
		}
	}

	#[test]
	fn what_canonical_keeps_is_read_back_as_the_zone_it_names() {
		let noon = instant("2024-01-01 12:00:00");
		for hours in ["-10", "+5.5", "0", "12.99999", "-167.99999", "100"] {
			let kept = canonical(hours).unwrap();
			let offset = zone_of(&kept).expect(&kept).offset_at(noon).seconds();
			assert_eq!(offset, (hours.parse::<f64>().unwrap() * 3600.0).trunc() as i64, "{hours}");
		}
		for name in ["utc", "asia/tokyo", "America/New_york", "est5edt", "abc+5"] {
			let kept = canonical(name).unwrap();
			assert!(zone_of(&kept).is_some(), "{name} is kept as {kept}");
			assert_eq!(canonical(&kept).unwrap(), kept, "{name}");
		}
	}

	/// The offsets PostgreSQL 17 prints after the time of a `timestamptz` in each zone.
	#[test]
	fn an_instant_has_the_offset_its_zone_keeps_at_it() {
		for (zone, utc, offset) in [
			("Asia/Tokyo", "2024-03-10 12:00:00", "+09"),
			("Asia/Tokyo", "2150-07-01 12:00:00", "+09"),
			("Asia/Tokyo", "0001-01-01 12:00:00", "+09:18:59"),
			// Daylight saving time begins at 02:00 and ends at 02:00 by the clocks that are
			// turned: 07:00 and 06:00 UTC.
			("America/New_York", "2024-03-10 06:59:59", "-05"),
			("America/New_York", "2024-03-10 07:00:00", "-04"),
			("America/New_York", "2024-11-03 05:59:59", "-04"),
			("America/New_York", "2024-11-03 06:00:00", "-05"),
			("Europe/London", "2024-03-31 00:59:59", "+00"),
			("Europe/London", "2024-03-31 01:00:00", "+01"),
			("Europe/London", "2024-10-27 00:59:59", "+01"),
			("Europe/London", "2024-10-27 01:00:00", "+00"),
			// The mean time of the place, before the zone adopted a standard one, has seconds.
			("America/New_York", "1850-01-01 00:00:00", "-04:56:02"),
			("America/New_York", "0001-01-01 00:00:00", "-04:56:02"),
			("Asia/Kolkata", "1850-01-01 00:00:00", "+05:53:28"),
			("Asia/Kolkata", "2024-06-01 00:00:00", "+05:30"),
			("Europe/Brussels", "1880-01-01 00:00:00", "+00:17:30"),
			("Europe/Brussels", "1937-07-01 00:00:00", "+01"),
			("Europe/Brussels", "1940-06-01 00:00:00", "+02"),
			// Offsets of half and three quarters of an hour, and of more than twelve.
			("Australia/Lord_Howe", "2024-06-01 00:00:00", "+10:30"),
			("Australia/Lord_Howe", "2024-01-01 00:00:00", "+11"),
			("Asia/Kathmandu", "2024-01-01 00:00:00", "+05:45"),
			("Pacific/Chatham", "2024-01-01 00:00:00", "+13:45"),
			("America/St_Johns", "2024-01-01 00:00:00", "-03:30"),
			("Pacific/Kiritimati", "2024-01-01 00:00:00", "+14"),
			("Pacific/Apia", "2011-12-30 09:59:59", "-10"),
			("Pacific/Apia", "2011-12-30 10:00:00", "+14"),
			// The names of the database whose offset is the opposite of the POSIX sign.
			("Etc/GMT+12", "2024-01-01 00:00:00", "-12"),
			("Etc/GMT-14", "2024-01-01 00:00:00", "+14"),
		] {
			assert_eq!(offset_text(zone, utc), offset, "{zone} at {utc}");
		}
	}

	/// After the database's tables end the rules of a zone that has daylight saving time go on,
	/// as PostgreSQL goes on with the rule that ends the zone's file.
	#[test]
	fn the_rules_of_a_zone_go_on_after_the_database_ends() {
		for (zone, utc, offset) in [
			("America/New_York", "2099-07-01 12:00:00", "-04"),
			("America/New_York", "2100-01-01 12:00:00", "-05"),
			("America/New_York", "2100-03-14 06:59:59", "-05"),
			("America/New_York", "2100-03-14 07:00:00", "-04"),
			("America/New_York", "2100-11-07 05:59:59", "-04"),
			("America/New_York", "2100-11-07 06:00:00", "-05"),
			("America/New_York", "2101-03-13 06:59:59", "-05"),
			("America/New_York", "2101-03-13 07:00:00", "-04"),
			("America/New_York", "2101-11-06 05:59:59", "-04"),
			("America/New_York", "2101-11-06 06:00:00", "-05"),
			("America/New_York", "2400-03-12 06:59:59", "-05"),
			("America/New_York", "2400-03-12 07:00:00", "-04"),
			("America/New_York", "2400-11-05 05:59:59", "-04"),
			("America/New_York", "2400-11-05 06:00:00", "-05"),
			("America/New_York", "9999-07-01 12:00:00", "-04"),
			("America/New_York", "9999-12-31 23:59:59", "-05"),
			("Europe/Berlin", "2100-03-28 00:59:59", "+01"),
			("Europe/Berlin", "2100-03-28 01:00:00", "+02"),
			("Europe/Berlin", "2100-10-31 00:59:59", "+02"),
			("Europe/Berlin", "2100-10-31 01:00:00", "+01"),
			("Australia/Sydney", "2100-04-03 15:59:59", "+11"),
			("Australia/Sydney", "2100-04-03 16:00:00", "+10"),
			("Australia/Sydney", "2100-10-02 15:59:59", "+10"),
			("Australia/Sydney", "2100-10-02 16:00:00", "+11"),
			("Australia/Sydney", "2150-07-01 12:00:00", "+10"),
			("Australia/Sydney", "2150-01-01 12:00:00", "+11"),
			("Australia/Sydney", "9999-01-01 12:00:00", "+11"),
			("America/Santiago", "2150-01-01 12:00:00", "-03"),
			("America/Santiago", "2150-07-01 12:00:00", "-04"),
			// A zone with no daylight saving time keeps its offset.
			("Asia/Tokyo", "2150-07-01 12:00:00", "+09"),
			("Europe/Istanbul", "2150-07-01 12:00:00", "+03"),
		] {
			assert_eq!(offset_text(zone, utc), offset, "{zone} at {utc}");
		}
	}

	#[test]
	fn the_clocks_of_a_named_zone_show_an_instant() {
		for (zone, utc, local, offset) in [
			("America/New_York", "2024-03-10 07:00:00", "2024-03-10 03:00:00", -4 * 3600),
			("America/New_York", "2024-11-03 06:00:00", "2024-11-03 01:00:00", -5 * 3600),
			("Asia/Kolkata", "1850-01-01 00:00:00", "1850-01-01 05:53:28", 5 * 3600 + 3208),
		] {
			let (clocks, shown) = named(zone).local_of(instant(utc)).expect(zone);
			assert_eq!((clocks, shown.seconds()), (instant(local), i64::from(offset)), "{zone}");
		}
		// Clocks outside the supported years are not shown.
		assert_eq!(
			Zone::UTC.local_of(NaiveDateTime::MAX),
			Some((NaiveDateTime::MAX, ZoneOffset::UTC))
		);
		assert_eq!(named("Asia/Tokyo").local_of(NaiveDateTime::MAX), None);
	}

	/// The instants PostgreSQL 17 reads a `timestamp` as in each zone: where the clocks are turned
	/// back the later of the two, where they are turned forward the one the offset before the
	/// change gives.
	#[test]
	fn the_clocks_of_a_zone_are_read_as_postgresql_reads_them() {
		for (zone, local, utc) in [
			("Asia/Tokyo", "2024-06-01 12:00:00", "2024-06-01 03:00:00"),
			("Asia/Tokyo", "1948-05-02 00:30:00", "1948-05-01 15:30:00"),
			("Asia/Kolkata", "1850-01-01 00:00:00", "1849-12-31 18:06:32"),
			("Asia/Kolkata", "2024-06-01 12:00:00", "2024-06-01 06:30:00"),
			("America/New_York", "0001-01-01 00:00:00", "0001-01-01 04:56:02"),
			("America/New_York", "1850-01-01 00:00:00", "1850-01-01 04:56:02"),
			("Europe/Brussels", "1880-01-01 00:00:00", "1879-12-31 23:42:30"),
			("Europe/Brussels", "1892-06-01 00:00:00", "1892-06-01 00:00:00"),
			("Europe/Brussels", "1937-07-01 12:00:00", "1937-07-01 11:00:00"),
			// Clocks turned forward at 02:00 to 03:00: 02:00 to 02:59:59 are not shown.
			("America/New_York", "2024-03-10 01:59:59", "2024-03-10 06:59:59"),
			("America/New_York", "2024-03-10 02:00:00", "2024-03-10 07:00:00"),
			("America/New_York", "2024-03-10 02:30:00", "2024-03-10 07:30:00"),
			("America/New_York", "2024-03-10 02:59:59", "2024-03-10 07:59:59"),
			("America/New_York", "2024-03-10 03:00:00", "2024-03-10 07:00:00"),
			("Europe/London", "2024-03-31 00:59:59", "2024-03-31 00:59:59"),
			("Europe/London", "2024-03-31 01:00:00", "2024-03-31 01:00:00"),
			("Europe/London", "2024-03-31 01:30:00", "2024-03-31 01:30:00"),
			("Europe/London", "2024-03-31 02:00:00", "2024-03-31 01:00:00"),
			// Clocks turned back at 02:00 to 01:00: 01:00 to 01:59:59 are shown twice.
			("America/New_York", "2024-11-03 00:59:59", "2024-11-03 04:59:59"),
			("America/New_York", "2024-11-03 01:00:00", "2024-11-03 06:00:00"),
			("America/New_York", "2024-11-03 01:30:00", "2024-11-03 06:30:00"),
			("America/New_York", "2024-11-03 01:59:59", "2024-11-03 06:59:59"),
			("America/New_York", "2024-11-03 02:00:00", "2024-11-03 07:00:00"),
			("Europe/London", "2024-10-27 00:30:00", "2024-10-26 23:30:00"),
			("Europe/London", "2024-10-27 01:00:00", "2024-10-27 01:00:00"),
			("Europe/London", "2024-10-27 01:30:00", "2024-10-27 01:30:00"),
			("Europe/London", "2024-10-27 02:00:00", "2024-10-27 02:00:00"),
			// A change of half an hour.
			("Australia/Lord_Howe", "2024-04-07 01:15:00", "2024-04-06 14:15:00"),
			("Australia/Lord_Howe", "2024-04-07 01:45:00", "2024-04-06 15:15:00"),
			("Australia/Lord_Howe", "2024-04-07 02:15:00", "2024-04-06 15:45:00"),
			("Australia/Lord_Howe", "2024-10-06 01:59:59", "2024-10-05 15:29:59"),
			("Australia/Lord_Howe", "2024-10-06 02:00:00", "2024-10-05 15:30:00"),
			("Australia/Lord_Howe", "2024-10-06 02:15:00", "2024-10-05 15:45:00"),
			("Australia/Lord_Howe", "2024-10-06 02:30:00", "2024-10-05 15:30:00"),
			// A whole day skipped when a zone moved to the other side of the date line.
			("Pacific/Apia", "2011-12-29 23:59:59", "2011-12-30 09:59:59"),
			("Pacific/Apia", "2011-12-30 00:00:00", "2011-12-30 10:00:00"),
			("Pacific/Apia", "2011-12-30 12:00:00", "2011-12-30 22:00:00"),
			("Pacific/Apia", "2011-12-31 00:00:00", "2011-12-30 10:00:00"),
			// After the database's tables end.
			("America/New_York", "2100-03-14 02:30:00", "2100-03-14 07:30:00"),
			("America/New_York", "2100-11-07 01:30:00", "2100-11-07 06:30:00"),
			("America/New_York", "9999-11-07 01:30:00", "9999-11-07 06:30:00"),
			("America/Santiago", "2024-04-06 23:30:00", "2024-04-07 03:30:00"),
			("America/Santiago", "2024-09-08 00:30:00", "2024-09-08 04:30:00"),
			("America/Sao_Paulo", "2018-11-04 00:30:00", "2018-11-04 03:30:00"),
			("America/Sao_Paulo", "2019-02-16 23:30:00", "2019-02-17 02:30:00"),
		] {
			assert_eq!(named(zone).utc_of(instant(local)), Some(instant(utc)), "{zone} at {local}");
		}
	}

	#[test]
	fn the_clocks_of_a_fixed_zone_are_read_by_its_offset() {
		let hst = zone_of("<-10>+10").expect("a zone");
		assert_eq!(
			hst.utc_of(instant("2022-01-01 00:00:00")),
			Some(instant("2022-01-01 10:00:00"))
		);
		let ist = zone_of("<+05:30>-05:30").expect("a zone");
		assert_eq!(
			ist.utc_of(instant("2022-01-01 00:00:00")),
			Some(instant("2021-12-31 18:30:00"))
		);
		// A time too far from UTC's range is not read.
		assert_eq!(hst.utc_of(NaiveDateTime::MAX), None);
		assert_eq!(named("America/New_York").utc_of(NaiveDateTime::MAX), None);
		assert_eq!(named("America/New_York").utc_of(NaiveDateTime::MIN), None);
	}
}
