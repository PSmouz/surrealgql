-- `SECURITY` is set once per `DEFINE FUNCTION`; a second clause is refused rather than
-- silently overriding the first.
DEFINE FUNCTION fn::x() { RETURN 1; } SECURITY DEFINER SECURITY INVOKER;
