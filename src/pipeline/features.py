"""Feature sets for the ablation, selected by column name. One place, used by training, streaming and the dashboard.

Each set adds to the previous one:
  A    calendar + nature of the predicted night (nn_*), oblast geography
  B    fair model: A + own history (alerts of today and earlier, Air Force launch counts, days since a massive attack)
  C    context: B + GDELT, scheduled diplomacy, strikes on Russia, energy, casualties (lagged)
  D    channel model: C + Telegram-derived counts (attack posts, LLM diplomacy counts; lagged)
  D+   channel forecast at 18:00: D + warning posts 12:00-18:00 Kyiv time today (tgw_*)
Midnight nowcast (separately labelled, known at 24:00):
  B24  B + alerts 18:00-24:00 tonight (now24_*)
  D+24 D+ + warning posts 18:00-24:00 Kyiv time (tgw24_*)

Every column must match a pattern below; anything else is an error, so new gold columns cannot slip into a model.
"""
import re

LAG = r"(_lag\d+|_mean\d+)"
NN_CAL = r"nn_(moon_phase_day|moon_illumination|darkness_hours|weekday|iso_week|month|holiday_ua|holiday_ru)"
NN_WEATHER = r"nn_(cloud_cover_mean|cloud_low_mean|precip_mm|snowfall_cm|wind_mean_kmh|gust_max_kmh|temp_mean_c|humidity_mean)"
GDELT = r"(all|ru_ua_conflict|ua_ru_conflict|us_ru_diplomacy|us_ua_diplomacy|ru_ua_diplomacy|threats_by_ru|in_russia_conflict)_(events|tone|goldstein)"
TG_LLM = r"(diplomacy_posts|peace_talks_positive|peace_talks_negative|threat_or_ultimatum|sanctions|aid_to_ukraine|mentions_trump|mentions_putin|mentions_zelensky)"

# (pattern, set) per level; full-match on the column name. "{LAG}?" = same-day value allowed (known at 18:00).
PATTERNS = {
    "national": [
        (rf"{NN_CAL}|{NN_WEATHER}|days_to_holiday", "A"),
        (rf"(launched|shot_down|hit_locations|alert_hours_share_avg|alert_starts_total){LAG}?|days_since_big_attack", "B"),
        (rf"({GDELT}|ua_strike_\w+|civ_killed|civ_injured|energy_strike_posts|outage_posts){LAG}"
         r"|dip_sched|days_since_dip_event|days_to_dip_event", "C"),
        (rf"{TG_LLM}{LAG}", "D"),
        (r"tgw_\w+", "D+"),
        (r"now24_\w+", "B24"),
        (r"tgw24_\w+", "D+24"),
    ],
    "oblast": [
        (rf"lat|lon|frontline|occupation_level|{NN_CAL}|{NN_WEATHER}|nat_days_to_holiday", "A"),
        (rf"(alert_hours_share|alert_hours_any|night_alert_hours_share|alert_starts){LAG}?"
         r"|late_alert_hours_share|evening_alert_hours_share"
         rf"|nat_(launched|shot_down|hit_locations|alert_hours_share_avg|alert_starts_total){LAG}?|nat_days_since_big_attack", "B"),
        (rf"obl_gdelt_conflict{LAG}|(obl_killed|obl_injured|obl_energy_strike_posts|obl_outage_posts){LAG}"
         rf"|nat_({GDELT}|ua_strike_\w+|civ_killed|civ_injured|energy_strike_posts|outage_posts){LAG}"
         r"|nat_dip_sched|nat_days_since_dip_event|nat_days_to_dip_event", "C"),
        (rf"obl_attack_posts{LAG}|nat_{TG_LLM}{LAG}", "D"),
        (r"tgw_\w+", "D+"),
        (r"now24_\w+", "B24"),
        (r"tgw24_\w+", "D+24"),
    ],
}
# which groups each set contains
SETS = {
    "A": ["A"], "B": ["A", "B"], "C": ["A", "B", "C"], "D": ["A", "B", "C", "D"], "D+": ["A", "B", "C", "D", "D+"],
    "B24": ["A", "B", "B24"], "D+24": ["A", "B", "C", "D", "D+", "D+24"],
}
FORECAST_SETS = ["A", "B", "C", "D", "D+"]   # known at 18:00
NOWCAST_SETS = ["B24", "D+24"]               # known at 24:00, separately labelled

# columns that are never features: ids, targets, raw same-day event values not known at 18:00, past-night weather
NOT_FEATURES = re.compile(
    r"day|oblast_id|occupation|af_quality|nat_af_quality|y_next_\w+|"
    r"(obl_killed|obl_injured|obl_energy_strike_posts|obl_outage_posts|obl_attack_posts|obl_gdelt_conflict|obl_gdelt_tone)|"
    r"(cloud_cover_mean|cloud_low_mean|precip_mm|snowfall_cm|wind_mean_kmh|gust_max_kmh|temp_mean_c|humidity_mean)|"
    r"(moon_phase_day|moon_illumination|darkness_hours|weekday|iso_week|month|holiday_ua|holiday_ru|is_holiday)|"
    r"nat_(moon_phase_day|moon_illumination|darkness_hours|weekday|iso_week|holiday_ua|holiday_ru)|"
    rf"(dip_event|dip_talks|dip_pressure|military_milestone)|nat_(dip_event|dip_talks|dip_pressure|military_milestone)|"
    rf"({GDELT}|all_mentions|\w+_mentions|ua_strike_\w+|civ_killed|civ_injured|energy_strike_posts|outage_posts|{TG_LLM})|"
    r"evening_alert_hours_share_avg|big_attack|dip_sched_flag"
)


def group_of(col, level):
    for pat, g in PATTERNS[level]:
        if re.fullmatch(pat, col):
            return g
    return None


def feature_columns(columns, level, feature_set, numeric=None):
    """Columns of feature_set (cumulative). numeric: optional set of numeric/boolean column names to keep."""
    groups = set(SETS[feature_set])
    out = []
    for c in columns:
        g = group_of(c, level)
        if g is None:
            continue
        if numeric is not None and c not in numeric:
            continue
        if g in groups:
            out.append(c)
    return out


def unassigned(columns, level):
    """Columns that are neither a feature nor explicitly excluded: should be empty."""
    return [c for c in columns if group_of(c, level) is None and not NOT_FEATURES.fullmatch(c)]
