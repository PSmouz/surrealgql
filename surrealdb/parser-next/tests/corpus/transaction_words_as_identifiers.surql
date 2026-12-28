-- `BEGIN`, `CANCEL`, and `COMMIT` are ordinary identifiers everywhere except
-- as a lone statement of a nested body.
SELECT begin, cancel, commit FROM t;
SELECT commit FROM t;
SELECT * FROM t WHERE cancel = true;
SELECT * FROM t ORDER BY commit;
RETURN cancel;
RETURN begin + commit;
UPDATE t SET commit = 1, cancel = 2;
RETURN $x.cancel;
RETURN { begin: 1, cancel: 2, commit: 3 };
RETURN commit:1;
RETURN `cancel`;
RETURN fn::cancel();
IF true { cancel = 1 };
IF true { RETURN commit };
IF cancel THEN 1 ELSE 2 END;
IF true { SELECT commit FROM t };
FOR $i IN [1] { SELECT cancel FROM t };
LET $f = || cancel + 1;
BEGIN;
CREATE a:1;
COMMIT;
BEGIN TRANSACTION;
CANCEL TRANSACTION;
