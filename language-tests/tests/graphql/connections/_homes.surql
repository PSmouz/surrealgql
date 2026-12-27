/**
[env]
namespace = true
database = true
auth = { level = "owner" }

[test]
run = false
reason = "Seven homes, some with the same number of rooms and some without a price"
*/

DEFINE CONFIG GRAPHQL TABLES AUTO FUNCTIONS NONE;

DEFINE TABLE image SCHEMAFULL;
DEFINE FIELD url ON image TYPE string;
DEFINE TABLE home SCHEMAFULL;
DEFINE FIELD name ON home TYPE string;
DEFINE FIELD rooms ON home TYPE int;
DEFINE FIELD kind ON home TYPE 'flat' | 'house';
DEFINE FIELD price ON home TYPE option<decimal>;
DEFINE FIELD gallery ON home TYPE array<record<image>>;
DEFINE TABLE has_image TYPE RELATION FROM home TO image SCHEMAFULL;
DEFINE FIELD room ON has_image TYPE string;

FOR $i IN [1, 2, 3, 4, 5, 6, 7] {
	CREATE type::record('image', $i) SET url = <string> $i + '.jpg';
	CREATE type::record('home', $i) SET
		name = <string> $i,
		rooms = $i % 3,
		kind = IF $i % 2 = 0 { 'flat' } ELSE { 'house' },
		price = IF $i > 5 { NONE } ELSE { <decimal> (10 - $i) },
		gallery = [];
};
UPDATE home:1 SET gallery = [image:3, image:1, image:99, image:2];
RELATE home:1->has_image:1->image:4 SET room = 'kitchen';
RELATE home:1->has_image:2->image:3 SET room = 'attic';
RELATE home:1->has_image:3->image:2 SET room = 'kitchen';
