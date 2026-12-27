/**
[env]
namespace = true
database = true
auth = { level = "owner" }

[test]
run = false
reason = "Definitions that GraphQL has no form for, or that want a name somebody else has"
*/

DEFINE CONFIG GRAPHQL TABLES AUTO FUNCTIONS AUTO;

DEFINE TABLE ordinary SCHEMAFULL;
DEFINE FIELD name ON ordinary TYPE string;

-- Every kind there is.
DEFINE TABLE odd SCHEMAFULL;
DEFINE FIELD a_set ON odd TYPE set<int>;
DEFINE FIELD a_range ON odd TYPE range;
DEFINE FIELD a_regex ON odd TYPE regex;
DEFINE FIELD a_mix ON odd TYPE int | string;
DEFINE FIELD numbers ON odd TYPE int | decimal;
DEFINE FIELD nothing ON odd TYPE none;
DEFINE FIELD anything ON odd TYPE any;
-- A column without a type is not part of the API.
DEFINE FIELD whatever ON odd;
DEFINE FIELD shape ON odd TYPE geometry<point | polygon>;
DEFINE FIELD link ON odd TYPE option<record>;
DEFINE FIELD links ON odd TYPE array<record<ordinary | odd>>;
DEFINE FIELD literal ON odd TYPE 1 | 'one' | true;
DEFINE FIELD nested ON odd TYPE array<array<int>>;
-- Names that the API uses itself.
DEFINE FIELD and ON odd TYPE option<int>;
DEFINE FIELD or ON odd TYPE option<int>;
DEFINE FIELD not ON odd TYPE option<int>;
DEFINE FIELD count ON odd TYPE option<int>;
DEFINE FIELD cursor ON odd TYPE option<int>;
DEFINE FIELD node ON odd TYPE option<int>;
-- Names that GraphQL cannot write, and two columns that end up with the same one.
DEFINE FIELD `with-dash` ON odd TYPE option<int>;
DEFINE FIELD `with dash` ON odd TYPE option<int>;
DEFINE FIELD `1st` ON odd TYPE option<int>;
DEFINE FIELD __secret ON odd TYPE option<int>;

-- Tables with names that are taken, and two that give the same type.
DEFINE TABLE query SCHEMAFULL;
DEFINE FIELD name ON query TYPE string;
DEFINE TABLE node SCHEMAFULL;
DEFINE FIELD name ON node TYPE string;
DEFINE TABLE page_info SCHEMAFULL;
DEFINE FIELD name ON page_info TYPE string;
DEFINE TABLE same_name SCHEMAFULL;
DEFINE FIELD name ON same_name TYPE string;
DEFINE TABLE sameName SCHEMAFULL;
DEFINE FIELD name ON sameName TYPE string;
DEFINE TABLE empty SCHEMALESS;

-- Functions with every kind of argument.
DEFINE FUNCTION fn::by_record($one: record<ordinary>) -> string { RETURN $one.name };
DEFINE FUNCTION fn::by_any_record($one: record) -> string { RETURN record::tb($one) };
DEFINE FUNCTION fn::by_records($many: array<record<ordinary>>) -> int { RETURN array::len($many) };
DEFINE FUNCTION fn::by_optional($one: option<record<ordinary>>) -> bool { RETURN $one = NONE };
DEFINE FUNCTION fn::by_function($call: function) -> int { RETURN 1 };
DEFINE FUNCTION fn::by_object($data: { name: string, size: int }) -> int { RETURN $data.size };
DEFINE FUNCTION fn::by_geometry($at: geometry<point>) -> bool { RETURN true };
DEFINE FUNCTION fn::untyped($x: any) -> int { RETURN 1 };

CREATE ordinary:1 SET name = 'fine';
CREATE odd:1 SET
	a_set = {1, 2,}, a_range = 1..5, a_regex = /a+/, a_mix = '42', numbers = 1.5dec, nothing = NONE,
	anything = { free: 'form' }, whatever = [1, 'two'], shape = (1.5, 2.5), link = ordinary:1,
	links = [ordinary:1, odd:1, ordinary:99], literal = 'one', nested = [[1], [2, 3]],
	and = 1, or = 2, not = 3, count = 4, cursor = 5, node = 6, `with-dash` = 7, `with dash` = 8, `1st` = 9;
CREATE same_name:1 SET name = 'snake';
CREATE sameName:1 SET name = 'camel';
