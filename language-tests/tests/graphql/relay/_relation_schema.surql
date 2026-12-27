/**
[env]
namespace = true
database = true
auth = { level = "owner" }

[test]
run = false
reason = "Shared schema for relation connection tests: two relations from the same table to the same target, each carrying its own payload"
*/

DEFINE CONFIG GRAPHQL TABLES AUTO FUNCTIONS NONE;

DEFINE TABLE home SCHEMAFULL;
DEFINE FIELD name ON home TYPE string;

DEFINE TABLE amenity SCHEMAFULL;
DEFINE FIELD label ON amenity TYPE string;

-- Two relations, same source, same target, different edge payloads. Naming a
-- connection after the target alone would collapse these into one type and lose
-- one of the payloads.
DEFINE TABLE has_amenity TYPE RELATION FROM home TO amenity SCHEMAFULL;
DEFINE FIELD category ON has_amenity TYPE string;

DEFINE TABLE wants_amenity TYPE RELATION FROM home TO amenity SCHEMAFULL;
DEFINE FIELD priority ON wants_amenity TYPE int;

CREATE amenity:pool SET label = "Pool";
CREATE amenity:wifi SET label = "Wifi";
CREATE home:one SET name = "One";

-- A multi-target relation: the node is a union of its targets.
DEFINE TABLE service SCHEMAFULL;
DEFINE FIELD label ON service TYPE string;
DEFINE TABLE has_image TYPE RELATION FROM home TO amenity | service SCHEMAFULL;
DEFINE FIELD alt ON has_image TYPE string;

CREATE service:spa SET label = "Spa";

-- A relation carrying a nested array-of-object property, which belongs on the
-- edge just like a scalar one does.
DEFINE TABLE has_review TYPE RELATION FROM home TO amenity SCHEMAFULL;
DEFINE FIELD photos ON has_review TYPE array<object>;
DEFINE FIELD photos.*.url ON has_review TYPE string;

RELATE home:one->has_amenity:a->amenity:pool SET category = "leisure";
RELATE home:one->has_amenity:b->amenity:wifi SET category = "utility";
RELATE home:one->wants_amenity:c->amenity:pool SET priority = 3;
RELATE home:one->has_image:i->service:spa SET alt = "Spa photo";
RELATE home:one->has_review:r->amenity:pool SET photos = [{ url: "a.jpg" }, { url: "b.jpg" }];
