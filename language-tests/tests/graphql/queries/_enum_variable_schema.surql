/**
[env]
namespace = true
database = true
auth = { level = "owner" }

[test]
run = false
reason = "Schema fixture for enum values supplied through GraphQL variables"
*/

DEFINE CONFIG GRAPHQL TABLES AUTO FUNCTIONS NONE;

DEFINE TABLE home SCHEMAFULL;
DEFINE FIELD label ON home TYPE string;
DEFINE FIELD type ON home TYPE 'VILLA' | 'CONDO';
DEFINE FIELD tags ON home TYPE array<'NEW' | 'USED'>;

CREATE home:a SET label = "A", type = 'VILLA', tags = ['NEW'];
CREATE home:b SET label = "B", type = 'CONDO', tags = ['USED'];
