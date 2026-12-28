-- `SECURITY` is set once per `ALTER FUNCTION`; a second clause is refused rather than
-- silently overriding the first.
ALTER FUNCTION fn::x SECURITY DEFINER SECURITY INVOKER;
