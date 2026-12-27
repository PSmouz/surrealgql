/**
[env]
namespace = true
database = true
auth = { level = "owner" }

[test]
run = false
reason = "Definitions in snake_case, with and without an alias"
*/

DEFINE CONFIG GRAPHQL TABLES AUTO FUNCTIONS AUTO;
DEFINE TABLE guest_house SCHEMAFULL;
DEFINE FIELD room_number ON guest_house TYPE int;
DEFINE FIELD check_in ON guest_house TYPE option<string> GRAPHQL_ALIAS 'arrival';
DEFINE FIELD house_kind ON guest_house TYPE 'tree house' | 'log-cabin' | '1st class';
DEFINE FIELD price_list ON guest_house TYPE object;
DEFINE FIELD price_list.per_night ON guest_house TYPE object;
DEFINE FIELD price_list.per_night.in_euro ON guest_house TYPE int GRAPHQL_ALIAS 'inEuro';
DEFINE FIELD beds ON guest_house TYPE array<object>;
DEFINE FIELD beds.*.bed_size ON guest_house TYPE int;
DEFINE TABLE bus SCHEMAFULL GRAPHQL_ALIAS 'Coach';
DEFINE FIELD seats ON bus TYPE int;
DEFINE TABLE stops_at TYPE RELATION FROM bus TO guest_house SCHEMAFULL;
DEFINE FIELD minutes ON stops_at TYPE int;
DEFINE FUNCTION fn::free_rooms($house_kind: 'tree house' | 'tent') -> int { RETURN 3 };
