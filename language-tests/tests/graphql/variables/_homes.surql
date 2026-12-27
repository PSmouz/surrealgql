/**
[env]
namespace = true
database = true
auth = { level = "owner" }

[test]
run = false
reason = "Homes with an enum, a date, a link and nested objects, for the tests of variables"
*/

DEFINE CONFIG GRAPHQL TABLES AUTO FUNCTIONS NONE;

DEFINE TABLE host SCHEMAFULL;
DEFINE FIELD name ON host TYPE string;

DEFINE TABLE home SCHEMAFULL;
DEFINE FIELD name ON home TYPE string;
DEFINE FIELD kind ON home TYPE 'flat' | 'tree-house';
DEFINE FIELD host ON home TYPE option<record<host>>;
DEFINE FIELD built ON home TYPE datetime;
DEFINE FIELD stay ON home TYPE duration;
DEFINE FIELD price ON home TYPE object;
DEFINE FIELD price.per_night ON home TYPE object GRAPHQL_ALIAS 'perNight';
DEFINE FIELD price.per_night.in_euro ON home TYPE decimal GRAPHQL_ALIAS 'inEuro';
DEFINE FIELD beds ON home TYPE array<object>;
DEFINE FIELD beds.*.width ON home TYPE int;
DEFINE FIELD beds.*.kind ON home TYPE 'single' | 'double';

CREATE host:ann SET name = 'Ann';
CREATE host:ben SET name = 'Ben';
CREATE home:1 SET name = 'Barn', kind = 'flat', host = host:ann, built = d'2020-01-01T00:00:00Z', stay = 2d,
	price = { per_night: { in_euro: 80dec } }, beds = [{ width: 90, kind: 'single' }];
CREATE home:2 SET name = 'Nest', kind = 'tree-house', host = host:ben, built = d'2024-06-01T00:00:00Z', stay = 1w,
	price = { per_night: { in_euro: 120dec } }, beds = [{ width: 140, kind: 'double' }, { width: 90, kind: 'single' }];
CREATE home:3 SET name = 'Tent', kind = 'flat', built = d'2022-03-01T00:00:00Z', stay = 1d,
	price = { per_night: { in_euro: 30dec } }, beds = [];
