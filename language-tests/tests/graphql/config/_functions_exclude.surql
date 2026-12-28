/**
[env]
imports = ["./_calls.surql"]

[test]
run = false
reason = "Hides one function from the GraphQL schema"
*/
DEFINE CONFIG OVERWRITE GRAPHQL TABLES AUTO FUNCTIONS EXCLUDE fn::secret;
