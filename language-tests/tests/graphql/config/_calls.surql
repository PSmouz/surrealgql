/**
[env]
imports = ["../_schema.surql"]

[test]
run = false
reason = "Functions that a filter could call by their names"
*/
DEFINE FUNCTION fn::size($name: string) { RETURN string::len($name) };
DEFINE FUNCTION fn::secret($name: string) { RETURN string::len($name) };
