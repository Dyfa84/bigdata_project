"""Normalization rules for the free-text USGS ``place`` column.

USGS ``place`` looks like ``"70 km W of Firuzabad, Iran"``: the part after the
last ``", "`` is a country, a US state or a region. Rules below were built from
the real values found in the 2015–2024 raw file (see quality report).
"""

# Suffixes appended by USGS to special events: "Japan Earthquake", "Japan region", ...
SUFFIX_REGEX = r"(?i)\s+(earthquake sequence|earthquake|region)$"

# Abbreviations and aliases -> canonical region name
REGION_ALIASES = {
    "CA": "California",
    "MX": "Mexico",
    "OR": "Oregon",
    "NV": "Nevada",
    "Kahramanmaras": "Turkey",            # "Kahramanmaras earthquake sequence" (Feb. 2023)
    "Federated States of Micronesia": "Micronesia",
}

# Region (after aliasing) -> country
US_STATES = [
    "Alaska", "California", "Hawaii", "Idaho", "Montana", "Nevada", "North Carolina",
    "Oklahoma", "Oregon", "Texas", "Utah",
]
REGION_TO_COUNTRY = {state: "United States" for state in US_STATES}

# Places without ", " that are in fact a country / island group (exact match after
# removing the " region" suffix). Everything else without a comma is an oceanic
# feature (ridge, sea, rise...) and gets country = OCEANIC.
NO_COMMA_TO_COUNTRY = {
    "Vanuatu": "Vanuatu",
    "Solomon Islands": "Solomon Islands",
    "Tonga": "Tonga",
    "Fiji": "Fiji",
    "Kuril Islands": "Russia",
    "South Sandwich Islands": "South Georgia and the South Sandwich Islands",
    "South Georgia Island": "South Georgia and the South Sandwich Islands",
    "Kermadec Islands": "New Zealand",
    "Mariana Islands": "Northern Mariana Islands",
    "Easter Island": "Chile",
    "Macquarie Island": "Australia",
}
OCEANIC = "Oceanic / no country"
