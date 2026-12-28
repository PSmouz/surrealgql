/**
[env]
namespace = true
database = true
auth = { level = "owner" }

[test]
run = false
reason = "A flat in which somebody has checked things, which its tenants may not change"
*/

DEFINE CONFIG GRAPHQL TABLES AUTO FUNCTIONS NONE;
DEFINE ACCESS user ON DATABASE TYPE RECORD;
DEFINE TABLE user SCHEMAFULL;
DEFINE TABLE flat SCHEMAFULL PERMISSIONS FULL;
DEFINE FIELD name ON flat TYPE string;
DEFINE FIELD note ON flat TYPE option<object>;
DEFINE FIELD note.text ON flat TYPE string;
DEFINE FIELD heating ON flat TYPE option<object>;
DEFINE FIELD heating.kind ON flat TYPE string;
DEFINE FIELD heating.checked ON flat TYPE bool PERMISSIONS FOR update NONE;
DEFINE FIELD rooms ON flat TYPE option<array<object>>;
DEFINE FIELD rooms.*.beds ON flat TYPE int;
DEFINE FIELD rooms.*.checked ON flat TYPE option<bool> PERMISSIONS FOR update NONE;
DEFINE FIELD plan ON flat TYPE option<array<array<int>>>;
DEFINE FIELD OVERWRITE plan.*.* ON flat TYPE int PERMISSIONS FOR update NONE;
DEFINE FIELD scores ON flat TYPE option<object>;
DEFINE FIELD scores.* ON flat TYPE int PERMISSIONS FOR update NONE;

CREATE user:ann;
CREATE flat:1 SET name = 'Old', note = { text: 'warm' }, heating = { kind: 'gas', checked: true },
	rooms = [{ beds: 1, checked: true }, { beds: 2 }], plan = [[1, 2], [3]], scores = { light: 5 };
