/**
[env]
namespace = true
database = true
auth = { level = "owner" }

[test]
run = false
reason = "Homes that lead to records which are not there"
*/

DEFINE CONFIG GRAPHQL TABLES AUTO FUNCTIONS AUTO;
DEFINE TABLE host SCHEMAFULL;
DEFINE FIELD name ON host TYPE string;
DEFINE TABLE home SCHEMAFULL;
DEFINE FIELD name ON home TYPE string;
DEFINE FIELD host ON home TYPE record<host>;
DEFINE FIELD guide ON home TYPE option<record<host>>;
DEFINE FIELD notes ON home TYPE array<object>;
DEFINE FIELD notes.*.by ON home TYPE record<host>;
DEFINE FUNCTION fn::fails() -> int { THROW 'out of order' };
CREATE host:ann SET name = 'Ann';
CREATE home:1 SET name = 'Barn', host = host:ann, guide = host:gone, notes = [{ by: host:ann }, { by: host:gone }];
CREATE home:2 SET name = 'Tent', host = host:gone, notes = [];
