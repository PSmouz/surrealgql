/**
[env]
imports = ["./_calls.surql"]

[test]
run = false
reason = "Shows one function in the GraphQL schema"
*/
DEFINE CONFIG OVERWRITE GRAPHQL TABLES AUTO FUNCTIONS INCLUDE fn::size;
