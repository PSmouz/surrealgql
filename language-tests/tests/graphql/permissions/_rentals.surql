/**
[env]
namespace = true
database = true
auth = { level = "owner" }

[test]
run = false
reason = "Homes, their hosts and who booked them, with permissions on tables, records and columns"
*/

DEFINE CONFIG GRAPHQL TABLES AUTO FUNCTIONS NONE;
DEFINE ACCESS user ON DATABASE TYPE RECORD;

-- Everybody sees a user who is listed, and themselves. Nobody but an owner sees a password.
DEFINE TABLE user SCHEMAFULL PERMISSIONS
	FOR select WHERE listed OR id = $auth.id
	FOR update, delete WHERE id = $auth.id
	FOR create NONE;
DEFINE FIELD name ON user TYPE string;
DEFINE FIELD listed ON user TYPE bool DEFAULT false;
DEFINE FIELD email ON user TYPE option<string> PERMISSIONS FOR select WHERE id = $auth.id;
DEFINE FIELD password ON user TYPE string VALUE crypto::sha256($value) PERMISSIONS FOR select NONE;

-- A home is there for everybody when it is published, and always for its host.
DEFINE TABLE home SCHEMAFULL PERMISSIONS
	FOR select WHERE published OR host = $auth.id
	FOR create, update, delete WHERE host = $auth.id;
DEFINE FIELD name ON home TYPE string;
DEFINE FIELD published ON home TYPE bool DEFAULT false;
DEFINE FIELD host ON home TYPE record<user>;
DEFINE FIELD guides ON home TYPE array<record<user>>;

-- A booking is there for the guest who made it.
DEFINE TABLE books TYPE RELATION IN user OUT home SCHEMAFULL PERMISSIONS
	FOR select, create, delete WHERE in = $auth.id
	FOR update NONE;
DEFINE FIELD guests ON books TYPE int;

-- Nobody but an owner knows of these.
DEFINE TABLE ledger SCHEMAFULL PERMISSIONS NONE;
DEFINE FIELD amount ON ledger TYPE int;

CREATE user:ann SET name = 'Ann', listed = true, email = 'ann@example.com', password = 'a';
CREATE user:ben SET name = 'Ben', email = 'ben@example.com', password = 'b';
CREATE user:cleo SET name = 'Cleo', email = 'cleo@example.com', password = 'c';
CREATE home:1 SET name = 'Barn', published = true, host = user:ann, guides = [user:cleo, user:ann, user:ben];
CREATE home:2 SET name = 'Loft', published = true, host = user:cleo, guides = [];
CREATE home:3 SET name = 'Tent', host = user:ann, guides = [];
RELATE user:ben->books:1->home:1 SET guests = 2;
RELATE user:cleo->books:2->home:1 SET guests = 3;
RELATE user:ben->books:3->home:3 SET guests = 1;
CREATE ledger:1 SET amount = 100;
