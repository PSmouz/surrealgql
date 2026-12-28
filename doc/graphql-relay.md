# GraphQL for Relay

This fork of SurrealDB 4.1.5 generates a GraphQL API that [Relay](https://relay.dev) 21 can use as it
is. The schema of the database is the only description of it: there is no server code to write.

```surql
DEFINE CONFIG GRAPHQL TABLES AUTO FUNCTIONS AUTO;

DEFINE TABLE home SCHEMAFULL PERMISSIONS FOR select FULL;
DEFINE FIELD name ON home TYPE string;
DEFINE FIELD price ON home TYPE object;
DEFINE FIELD price.per_night ON home TYPE decimal GRAPHQL_ALIAS 'perNight';
DEFINE TABLE image SCHEMAFULL PERMISSIONS FOR select FULL;
DEFINE FIELD url ON image TYPE string;
DEFINE TABLE has_image TYPE RELATION FROM home TO image SCHEMAFULL PERMISSIONS FOR select FULL;
DEFINE FIELD room ON has_image TYPE option<string>;
```

| Relay | What the API gives for these tables |
|---|---|
| `node(id:)`, `@refetchable` | `interface Node { id: ID! }` on every table, `node(id: ID!): Node` |
| `@connection` on a root list | `homesConnection(first, after, last, before, filter, order)` |
| `@connection` on a relation | `home { hasImageConnection { edges { room node { url } } } }`, `image { hasImageInConnection }` |
| `@connection` inside a record | a list of links or of objects has a connection beside it, `tagsConnection` |
| `@appendNode`, `@prependNode` | `createHome(data:)` returns the new record; the edge type is `HomeEdge` |
| `@deleteRecord`, `@deleteEdge` | `deleteHome(id:): ID`, `deleteHomes(where:): [ID!]!` |
| `@defer` | the first part does not wait for it, over HTTP and WebSocket |
| `persistConfig` | `complete.queryMap.json` is loaded into the database as it is |

The endpoint is `/ns/<namespace>/db/<database>/graphql`, for HTTP and for WebSockets. `/graphql` with the headers
`surreal-ns` and `surreal-db` is the same, but a browser cannot add headers to a WebSocket.

## Names

A column keeps its SurrealQL name, or gets the one of its `GRAPHQL_ALIAS`. Everything else is made:

| | Rule | `home`, `has_image`, `price.per_night` |
|---|---|---|
| Types | PascalCase of the alias or name | `Home`, `HasImage`, `HomePrice` |
| One record, a list, a connection | camelCase, singular and plural | `home`, `homes`, `homesConnection` |
| Relations | from the source, and `In` from the target | `hasImage`, `hasImageIn`, and `…Connection` |
| Their connections | owner and field | `HomeHasImageConnection`, `HomeHasImageEdge` |
| Mutations | verb and type | `createHome`, `createHomes`, `updateHome`, `upsertHome`, `deleteHome` |
| Inputs | | `HomeFilterInput`, `HomeOrderInput`, `CreateHomeInput`, `CreateHomePriceInput` |
| Enum values | SCREAMING_SNAKE_CASE | `HomeOrderField.PRICE_PER_NIGHT` |
| Functions | `fn` and the path | `fn::rate::home` is `fnRateHome` |

When singular and plural are the same, a bulk field says so: `updateManyBooks`.

An alias on a relation table names the type, the traversal and the mutations. The two ends of a relation
take an alias like any column. The table has to exist first, because it defines them:

```surql
DEFINE TABLE books TYPE RELATION IN user OUT home SCHEMAFULL GRAPHQL_ALIAS 'booking';
DEFINE FIELD OVERWRITE in ON books TYPE record<user> GRAPHQL_ALIAS 'guest';
DEFINE FIELD OVERWRITE out ON books TYPE record<home> GRAPHQL_ALIAS 'home';
```

gives `booking { guest { … } home { … } }`, `createBooking(data: { guest: …, home: … })`, `user { booking }`
and `home { bookingIn }`. `DEFINE TABLE OVERWRITE` defines both ends anew, so repeat the aliases after it.

**When two things want one name,** or a definition has no form in GraphQL, the later one is left out and
the rest of the API stays. The server log and the description of the `Query` type say what is missing
and why. A `GRAPHQL_ALIAS` is the way out. A column without a `TYPE` is not part of the API.

## Ids

An id is written as SurrealQL writes it: `home:one`, `` home:`1` `` for the text `1`, `home:1` for the number,
`home:u'018f…'`, `home:['a', 1]`. Every id the API returns works wherever an id goes in: `node`, the field of
one record, filters, links in inputs, update, upsert and delete. Where the table is known, the key alone is
enough. The id of another table is an error there.

## Lists and connections

- Root lists and relations give 20 edges when neither `first` nor `last` is given, and at most 1000. A list
  inside a record gives all of its items. So does a plain list such as `homes` without a `limit`, and it has no
  highest one.
- `first` and `last`, `after` and `before` follow the Relay specification and may be combined. A negative
  number or a cursor of another list is an error.
- `order` sorts by any column, nested ones too, and `then` adds another. The id decides between equal rows,
  so pages have no gaps and no repeats. A cursor belongs to its order.
- `totalCount` counts everything the filter matches, whatever the page. It is only computed when asked for.
- A connection has no edge to a record the caller may not see, and does not count it.
- A filter that is `null`, missing or `{}` is no condition. `eq: null` finds records without a value. `lt` and
  `lte` match those too, as in SurrealQL, where a missing value comes before all others.
- A list of links leaves out what leads nowhere.
- `call` filters by what a function makes of a column. With `FUNCTIONS AUTO` in the config it can name every function
  the server allows the caller. With `INCLUDE` it takes the functions that are named there and no others, not even
  built-in ones, and with `EXCLUDE` all but those that are named. A function it does not take reads like one that
  does not exist. `FUNCTIONS NONE` takes `call` away.

## Writes

| Answer | Meaning |
|---|---|
| a record, an id | this is what was written or deleted |
| an error | nothing was written |
| `null` from a delete | there was no such record |
| `null` from another write, without an error | written, but the caller may not see it |

- An update or delete does not say whether a record is missing or hidden from the caller. A create does: it fails
  when the id is taken.
- `update` changes what it is given, and `null` takes a value away. `upsert` replaces the record, except in
  columns the caller cannot change. `create` on an id that exists fails.
- An object or a list that an upsert leaves out stays as the record has it, all of it, when something in it is not
  the caller's to change: when a column in it has `FOR update NONE` or a condition, or is `READONLY` and has a value.
  The same holds for an object that an item of a list leaves out, in an update too. Where there is only a condition,
  `null` takes the object away if the condition allows it.
- `createHomes` writes all of its records or none. Its list leaves out those the caller may not see.
- A table with `DROP` keeps no record. If its `create` permission is a condition, a create is an error unless a view
  or an event writes something. The API cannot know then whether the table took the record.
- `updateHomes`, `upsertHomes` and `deleteHomes` take only records the caller may see. Without a `where`,
  `updateHomes` and `deleteHomes` mean all of them, and `upsertHomes` creates one.
- Their answer has what was written, as far as the caller sees it. Records that match and that the caller may not
  write are left out without an error, unless that is all of them: then it is an error. No match at all is `[]`.
- An upsert never replaces a record the caller may not see. It is an error then, and so is a value that another
  record has in a `UNIQUE` index: the `UPSERT` of SurrealQL would change that record instead.
- A relation is created with its two ends. They cannot be changed afterwards.
- A value for a column with `FOR create NONE` or `FOR update NONE` is an error that names the column, unless an
  owner or editor sends it. For a record that is there, `null` is such a value too, also for an object or a list the
  column is in, and so is a list with fewer items than the caller sees, or an object in the place of a list. When a
  list of objects changes, what the caller may not change in it stays at its place.
- Where the permission of a column is a condition, only the database knows whether it holds. If not, it leaves the
  value out and says nothing, but the answer shows what the record has.
- No mutation leaves a record that breaks the types of its table: it is an error, and nothing is written. So a column
  that must have a value and gets it from a `DEFAULT` needs more than `FOR create NONE`, which keeps the default out
  as well. `FOR create WHERE $value = 'guest'` lets the default in, and nothing else.
- The same mutation in two fragments of a document runs twice.

**Somebody who may create a booking but not read it** gets `null` for a booking that was written. A page that needs
to name it sends an id of its own:

```js
const id = crypto.randomUUID();
commit({ variables: { data: { id, guest, home } } }); // createBooking(data: $data) { id }
```

There is a booking with this id when the answer has no error. The same id again is an error, so a form that is sent
twice does not book twice.

## Subscriptions

`home` sends the record after each change, and `null` for a deletion. `homeChanged` says more, for Relay's
directives:

```graphql
subscription HomeChangesSubscription($connections: [ID!]!) {
  homeChanged {
    action                                                                # CREATED, UPDATED or DELETED
    record { id name }                                                    # updates the store by itself
    created @appendNode(connections: $connections, edgeTypeName: "HomeEdge") { id }   # a list: empty unless CREATED
    edge: deletedId @deleteEdge(connections: $connections)
    deletedId @deleteRecord
  }
}
```

Relay's compiler takes only the first of `@deleteEdge` and `@deleteRecord` on one field. So a mutation has one of
them: `@deleteEdge` takes the record out of the lists you name, `@deleteRecord` out of the store, where its edges
then lead to `null`. With both, as here, `@deleteEdge` comes first.

A change that hides a record from the subscriber still arrives, as an update in which only the `id` is left.

## `@defer`

A client that sends `Accept: multipart/mixed, application/json` gets one part for the query without its
deferred fragments, and one for each of them as soon as it is ready. Over the WebSocket the parts always
come one by one. Everybody else gets one normal response with everything in it. The schema has the directive,
which relay-compiler asks for.

The parts are the ones relay-runtime reads (`label`, `path`, `data`, `hasNext`, `extensions.is_final`), so Relay
needs no more than a network function that reads them:

```js
async function* readParts(response) {
  const boundary = /^multipart\/mixed;.*boundary="?([^";]+)/.exec(response.headers.get("content-type"))?.[1];
  if (!boundary) {
    yield await response.json();
    return;
  }
  const end = `\r\n--${boundary}`;
  const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
  let text = "";
  for (;;) {
    const { done, value } = await reader.read();
    if (done) return;
    text += value;
    const parts = text.split(end);
    text = parts.pop();
    for (const part of parts) yield JSON.parse(part.slice(part.indexOf("\r\n\r\n") + 4));
  }
}
```

- `if`, `label`, nested fragments, fragments in the edges of a connection and in mutations all work. The
  payload of a mutation can defer, the mutation itself cannot.
- A `COMPUTED` column that only a deferred fragment asks for is computed for that fragment, and does not hold
  up the first part. In the payload of a mutation the write itself computes it.
- The parts do not share a snapshot: every statement that reads is a transaction of its own, with or without
  `@defer`. Records the first part has read are not read again, so a deferred fragment shows them
  as the first part did. What it reads itself is as new as its own answer.
- The limits for depth and complexity count deferred fragments as well. Over HTTP the query timeout covers all parts.
- The path of an error in a deferred part starts at that part, which is where Relay looks for it.
- A proxy in front of the server must not collect the response before it passes it on.

## Persisted queries

A database keeps its queries in the table `graphql_query`. They survive a restart and are part of an export.
What relay-compiler writes with `persistConfig` is loaded with one request:

```sh
{
  echo 'DEFINE TABLE IF NOT EXISTS graphql_query SCHEMAFULL PERMISSIONS NONE;'
  echo 'DEFINE FIELD IF NOT EXISTS text ON graphql_query TYPE string;'
  echo 'FOR $query IN object::entries('
  cat data/complete.queryMap.json
  echo ') { UPSERT type::record("graphql_query", $query[0]) CONTENT { text: $query[1] } };'
} | curl --fail-with-body --data-binary @- "$URL/sql" -u "$USER:$PASS" \
    -H "surreal-ns: $NS" -H "surreal-db: $DB" -H "Accept: application/json"
```

The answer has one `"status"` for each statement; a script should stop at `"ERR"`. Old queries stay until
somebody deletes them, so that clients of the last release go on working. The file is read as SurrealQL, which does
not know two escapes of JSON: `\/`, and a character written as two `\u…`, as some tools write an emoji. relay-compiler
writes neither.

A client sends `{ "documentId": "<id>", "variables": { … } }`. The names `id` and `doc_id` work too, and so
does Apollo's `extensions.persistedQuery.sha256Hash`. This holds for queries, mutations and subscriptions, over
HTTP and WebSocket, with and without `@defer`. A query runs with the rights of whoever sends its id.

```surql
DEFINE PARAM $graphql_persisted_only VALUE true PERMISSIONS NONE;
```

makes a database refuse every other text, introspection included, from everybody but its owners and editors.
`REMOVE PARAM $graphql_persisted_only` takes that back.

**A public server** needs more than this parameter, which is only about GraphQL: a visitor could still send SurrealQL
to `/sql` and `/rpc`. Started like this, it refuses every query that visitors and record users make up, in any
language and for all of its databases, and still answers the persisted ones:

```sh
surreal start --allow-guests --deny-arbitrary-query guest,record --query-timeout 10s …
```

Signing in and up and the endpoints of `DEFINE API` stay open. The variables of a query are still the visitor's. So
use `FUNCTIONS NONE` or `INCLUDE` as well when one of them is a filter. And with a variable for `limit` or `first` it is
the visitor who says how much the database reads: 1000 edges at most, but any number of records in a plain list.

A permission such as `WHERE owner = $auth.id` lets a visitor in where `owner` is empty, because both sides are `NONE`
then. Write `WHERE $auth != NONE AND owner = $auth.id`.

## Errors

A field that fails is `null` where it stands, and its error has the `path`. This is also so when the type of the
field is non-null: the specification would remove its parent, up to the whole answer. Relay's
`@throwOnFieldError`, `@catch` and `@required` work with it.

A record somebody may not see answers as one that does not exist.

## Limits

`DEFINE CONFIG GRAPHQL … DEPTH n COMPLEXITY n` sets the limits for depth and complexity, and connections count
towards both. Complexity is the number of fields, not of records: `first: 1000` costs as much as `first: 1`.
A batch has at most 10 requests, and one WebSocket runs at most 100 operations at the same time, subscriptions
included. More is an error for everybody, and a batch that is too long does nothing at all. A request has to be JSON:
a form, which is how some clients send files, is an error.

A document may nest 64 levels and select 100,000 fields once its fragments are filled in. At most 128
brackets may be open at the same time, those of lists and objects in arguments included. How long a list is does not
matter. A filter has at most 1,000 conditions. Each id of an `in` is one, `contains`, `startsWith`, `endsWith` and
`regex` on a text are two each, and the count of a relation is 20. More of them would keep the engine busy before a
timeout can end the query. A subscription takes about 500, fewer when they are nested, and is an error above that.
Other variables are only limited by the size of a request: `SURREAL_HTTP_MAX_GRAPHQL_BODY_SIZE` (1 MiB) and, for
a WebSocket, `SURREAL_WEBSOCKET_MAX_MESSAGE_SIZE` (128 MiB, which is a lot for a public server). There are many
ways to ask for a lot of work within these limits, so start a public server with `--query-timeout`. Over HTTP it is
about a request as a whole. Over a WebSocket it is about each statement, and an operation can have many.
SurrealDB's limit for sign-ins, `SURREAL_HTTP_AUTH_RATE_LIMIT_ENABLED`, does not count `signIn` and `signUp` of the API,
upstream neither. Where that matters, leave them out of the persisted queries.

## What is different from upstream

- The names above. Upstream has `_filter_home`, `HOME_CATEGORY_ENUM_…`, `home_aggregate` and so on.
- `Node`, typed nested objects and inputs, connections with `order`, `last`, `before` and the columns of the
  relation, `…Changed` subscriptions, `@defer` and persisted queries are new.
- Ids work in both directions. A write that did nothing is an error, and so is a value for a column only owners and
  editors may write. No write leaves a record that breaks the types of its table. A delete returns ids.
- A definition GraphQL cannot express costs only itself, not the API.
- Field errors have a path, and variables work wherever a literal does.
- `--deny-arbitrary-query` does not refuse persisted queries. What `FUNCTIONS` says in the config also holds for `call`
  in filters. Batches and WebSockets have the limits above, and a form is no request.
- The code is in `surrealdb/core/src/graphql/` and `surrealdb/server/src/graphql/`, tests are in
  `language-tests/tests/graphql/` and `tests/graphql_integration.rs`. async-graphql is not patched.
