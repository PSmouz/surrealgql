/**
[env]
namespace = true
database = true
auth = { level = "owner" }

[test]
run = false
reason = "Three parcels and their borders, with columns that are computed from others and one that nobody may compute"
*/

DEFINE CONFIG GRAPHQL TABLES AUTO FUNCTIONS NONE;

DEFINE TABLE parcel SCHEMAFULL;
DEFINE FIELD name ON parcel TYPE string;
DEFINE FIELD width ON parcel TYPE int;
DEFINE FIELD length ON parcel TYPE int;
DEFINE FIELD area ON parcel TYPE int COMPUTED width * length;
CREATE parcel:1 SET name = 'long', width = 1, length = 20;
CREATE parcel:2 SET name = 'small', width = 2, length = 3;
CREATE parcel:3 SET name = 'wide', width = 10, length = 4;

DEFINE TABLE borders TYPE RELATION FROM parcel TO parcel SCHEMAFULL;
DEFINE FIELD metres ON borders TYPE int;
DEFINE FIELD feet ON borders TYPE int COMPUTED metres * 3;
RELATE parcel:1->borders:1->parcel:2 SET metres = 4;
RELATE parcel:1->borders:2->parcel:3 SET metres = 9;
RELATE parcel:3->borders:3->parcel:1 SET metres = 9;
RELATE parcel:1->borders:4->parcel:4 SET metres = 1;

DEFINE FIELD broken ON parcel TYPE int COMPUTED { THROW 'nobody asked for this' };
DEFINE FIELD broken ON borders TYPE int COMPUTED { THROW 'nobody asked for this' };

DEFINE TABLE plot SCHEMAFULL;
DEFINE FIELD id ON plot TYPE [string, int];
DEFINE FIELD side ON plot TYPE int;
DEFINE FIELD area ON plot TYPE int COMPUTED side * side;
CREATE plot:['north', 1] SET side = 3;
CREATE plot:['south', 2] SET side = 5;
DEFINE FIELD broken ON plot TYPE int COMPUTED { THROW 'nobody asked for this' };
