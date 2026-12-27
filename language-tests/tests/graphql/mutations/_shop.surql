/**
[env]
namespace = true
database = true
auth = { level = "owner" }

[test]
run = false
reason = "Tables for the tests of writes: a default, a fixed column, a relation and an event"
*/

DEFINE CONFIG GRAPHQL TABLES AUTO FUNCTIONS NONE;

DEFINE TABLE item SCHEMAFULL;
DEFINE FIELD name ON item TYPE string ASSERT string::len($value) > 1;
DEFINE FIELD note ON item TYPE option<string>;
DEFINE FIELD stock ON item TYPE int DEFAULT 1;
DEFINE FIELD made ON item TYPE string READONLY;
DEFINE FIELD label ON item TYPE string COMPUTED name + '!';
DEFINE FIELD size ON item TYPE object;
DEFINE FIELD size.width ON item TYPE int;
DEFINE FIELD size.height ON item TYPE option<int>;

DEFINE TABLE shelf SCHEMAFULL;
DEFINE FIELD name ON shelf TYPE string;
DEFINE TABLE holds TYPE RELATION FROM shelf TO item SCHEMAFULL;
DEFINE FIELD place ON holds TYPE int;

CREATE item:pen SET name = 'Pen', note = 'blue', stock = 5, made = '2020', size = { width: 1, height: 10 };
CREATE item:cup SET name = 'Cup', made = '2021', size = { width: 8 };
CREATE shelf:top SET name = 'Top';
CREATE shelf:low SET name = 'Low';
RELATE shelf:top->holds:1->item:pen SET place = 1;
