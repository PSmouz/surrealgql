-- `BEGIN`, `COMMIT`, and `CANCEL` are top-level statements; standing alone as a
-- statement inside any block, control-flow branch, closure, or definition body
-- they are refused.
IF true { CANCEL };
IF true { BEGIN; COMMIT; };
IF true THEN CANCEL END;
IF true { COMMIT TRANSACTION };
FOR $i IN [1] { CANCEL };
FOR $i IN [1] { COMMIT TRANSACTION };
{ BEGIN; CREATE a:1; CANCEL };
{ COMMIT };
DEFINE FUNCTION fn::stop() { CANCEL };
DEFINE FUNCTION fn::txn() { BEGIN; CREATE a:1; COMMIT; };
LET $f = || { CANCEL };
LET $g = || COMMIT;
DEFINE EVENT ev ON t WHEN true THEN { CANCEL };
