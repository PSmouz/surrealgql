//! Printer unit tests and round-trip parsing tests for surrealdb-mysql.

use surrealdb_mysql::parser::parse_statement;
use surrealdb_mysql::printer::ToMySql;

#[test]
fn test_round_trip_select() {
	let sql = "SELECT `id`, `name` FROM `users` WHERE `age` >= 18 ORDER BY `id` DESC LIMIT 5, 10";
	let stmt = parse_statement(sql).unwrap();
	let printed = stmt.to_mysql_string();
	let stmt2 = parse_statement(&printed).unwrap();

	let mut s1 = stmt;
	let mut s2 = stmt2;
	s1.normalize_spans();
	s2.normalize_spans();
	assert_eq!(s1, s2);
}

#[test]
fn test_round_trip_insert() {
	let sql = "INSERT INTO `users` (`id`, `name`) VALUES (1, 'Alice'), (2, 'Bob') ON DUPLICATE KEY UPDATE `name` = 'Charlie'";
	let stmt = parse_statement(sql).unwrap();
	let printed = stmt.to_mysql_string();
	let stmt2 = parse_statement(&printed).unwrap();

	let mut s1 = stmt;
	let mut s2 = stmt2;
	s1.normalize_spans();
	s2.normalize_spans();
	assert_eq!(s1, s2);
}

#[test]
fn test_round_trip_update_delete() {
	let sql = "UPDATE `users` SET `name` = 'David' WHERE `id` = 3";
	let stmt = parse_statement(sql).unwrap();
	let printed = stmt.to_mysql_string();
	let stmt2 = parse_statement(&printed).unwrap();
	let mut s1 = stmt;
	let mut s2 = stmt2;
	s1.normalize_spans();
	s2.normalize_spans();
	assert_eq!(s1, s2);

	let sql = "DELETE FROM `users` WHERE `id` = 4";
	let stmt = parse_statement(sql).unwrap();
	let printed = stmt.to_mysql_string();
	let stmt2 = parse_statement(&printed).unwrap();
	let mut s1 = stmt;
	let mut s2 = stmt2;
	s1.normalize_spans();
	s2.normalize_spans();
	assert_eq!(s1, s2);
}

#[test]
fn test_round_trip_create_table_indexes() {
	let sql = "CREATE TABLE `t` (`a` INT, `b` INT, INDEX (`a`), KEY `by_b` (`b`), \
		 INDEX USING HASH (`a`, `b`), KEY `k` (`b` DESC, `a`(10)) USING BTREE, \
		 FULLTEXT INDEX `ft` (`a`), SPATIAL INDEX (`b`), UNIQUE KEY (`a`), PRIMARY KEY (`a`))";
	let stmt = parse_statement(sql).unwrap();
	let printed = stmt.to_mysql_string();
	let stmt2 = parse_statement(&printed).unwrap();
	let mut s1 = stmt;
	let mut s2 = stmt2;
	s1.normalize_spans();
	s2.normalize_spans();
	assert_eq!(s1, s2, "{printed}");
}

#[test]
fn test_round_trip_create_table_null_attribute() {
	let sql = "CREATE TABLE `t` (`a` INT NULL, `b` INT NOT NULL, `c` INT NULL AUTO_INCREMENT, \
	           `d` INT NOT NULL NULL)";
	let stmt = parse_statement(sql).unwrap();
	let printed = stmt.to_mysql_string();
	assert!(printed.contains("a INT NULL, "), "{printed}");
	let stmt2 = parse_statement(&printed).unwrap();
	let mut s1 = stmt;
	let mut s2 = stmt2;
	s1.normalize_spans();
	s2.normalize_spans();
	assert_eq!(s1, s2, "{printed}");
}

#[test]
fn test_round_trip_create_table_on_update() {
	let sql = "CREATE TABLE `t` (`a` DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE \
	           CURRENT_TIMESTAMP(6), `b` DATETIME ON UPDATE NOW() UNIQUE, `c` TIMESTAMP(3) ON UPDATE \
	           LOCALTIMESTAMP(3) DEFAULT NOW(3))";
	let stmt = parse_statement(sql).unwrap();
	let printed = stmt.to_mysql_string();
	assert!(printed.contains("a DATETIME(6) NOT NULL DEFAULT"), "{printed}");
	assert!(printed.contains(" ON UPDATE CURRENT_TIMESTAMP(6)"), "{printed}");
	assert!(printed.contains("b DATETIME ON UPDATE CURRENT_TIMESTAMP UNIQUE"), "{printed}");
	let stmt2 = parse_statement(&printed).unwrap();
	let mut s1 = stmt;
	let mut s2 = stmt2;
	s1.normalize_spans();
	s2.normalize_spans();
	assert_eq!(s1, s2, "{printed}");
}

#[test]
fn test_round_trip_ddl_tx() {
	let sql =
		"CREATE TABLE IF NOT EXISTS `users` (`id` INT PRIMARY KEY, `name` VARCHAR(255) NOT NULL)";
	let stmt = parse_statement(sql).unwrap();
	let printed = stmt.to_mysql_string();
	let stmt2 = parse_statement(&printed).unwrap();
	let mut s1 = stmt;
	let mut s2 = stmt2;
	s1.normalize_spans();
	s2.normalize_spans();
	assert_eq!(s1, s2);

	let sql = "START TRANSACTION READ ONLY";
	let stmt = parse_statement(sql).unwrap();
	let printed = stmt.to_mysql_string();
	let stmt2 = parse_statement(&printed).unwrap();
	let mut s1 = stmt;
	let mut s2 = stmt2;
	s1.normalize_spans();
	s2.normalize_spans();
	assert_eq!(s1, s2);
}

#[test]
fn test_round_trip_window() {
	let sql = "SELECT row_number() OVER (PARTITION BY `dept` ORDER BY `salary` DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM `employees` WINDOW `w` AS (PARTITION BY `dept`)";
	let stmt = parse_statement(sql).unwrap();
	let printed = stmt.to_mysql_string();
	let stmt2 = parse_statement(&printed).unwrap();
	let mut s1 = stmt;
	let mut s2 = stmt2;
	s1.normalize_spans();
	s2.normalize_spans();
	assert_eq!(s1, s2);
}

#[test]
fn test_round_trip_m01_extended() {
	let test_sqls = [
		"SELECT 1 WHERE `x` = ANY (SELECT `y` FROM `t`)",
		"SELECT 1 WHERE `x` < ALL (SELECT `y` FROM `t`)",
		"SELECT `dep`, SUM(`salary`) FROM `employees` GROUP BY `dep` WITH ROLLUP",
		"SELECT * FROM `users` USE INDEX (`idx1`)",
		"SHOW FULL TABLES",
		"SHOW FULL COLUMNS FROM `users`",
		"SHOW INDEX FROM `users`",
		"SHOW ENGINES",
		"SHOW COLLATION",
		"SHOW CHARACTER SET",
		"CREATE DATABASE IF NOT EXISTS `mydb`",
		"DROP DATABASE IF EXISTS `mydb`",
		"CREATE INDEX `idx_user` ON `users` (`email`, `created_at`)",
		"CREATE UNIQUE INDEX `uq_email` ON `users` (`email`)",
		"DROP INDEX `idx_user` ON `users`",
		"CREATE FULLTEXT INDEX `ft` ON `users` (`name`, `bio`)",
		"SELECT `id` FROM `docs` WHERE MATCH (`title`, `body`) AGAINST ('database tutorial' IN NATURAL LANGUAGE MODE)",
		"SELECT MATCH (`body`) AGAINST ('+mysql -oracle' IN BOOLEAN MODE) AS `score` FROM `docs`",
		"SELECT MATCH (`body`) AGAINST ('x' IN NATURAL LANGUAGE MODE WITH QUERY EXPANSION) FROM `docs`",
		"CREATE VIEW `my_view` AS SELECT `id` FROM `t`",
		"CREATE OR REPLACE VIEW `my_view` AS SELECT `id` FROM `t`",
		"DROP VIEW IF EXISTS `v1`, `v2`",
		"ALTER TABLE `users` ADD COLUMN `age` INT, DROP COLUMN `legacy`, RENAME TO `customers`",
		"CREATE USER IF NOT EXISTS 'admin'@'localhost' IDENTIFIED BY 'secret'",
		"DROP USER IF EXISTS 'admin'@'localhost'",
		"GRANT ALL ON *.* TO 'admin'@'localhost'",
		"REVOKE ALL ON *.* FROM 'admin'@'localhost'",
		"LOCK TABLES `t1` READ, `t2` WRITE",
		"UNLOCK TABLES",
		"PREPARE `stmt1` FROM 'SELECT * FROM users WHERE id = ?'",
		"EXECUTE `stmt1` USING @val",
		"DEALLOCATE PREPARE `stmt1`",
		"SELECT _utf8mb4'hello', _binary 0x01AF",
	];

	for sql in test_sqls {
		let stmt = parse_statement(sql)
			.unwrap_or_else(|e| panic!("Failed to parse initial SQL: {sql}, error: {e}"));
		let printed = stmt.to_mysql_string();
		let stmt2 = parse_statement(&printed)
			.unwrap_or_else(|e| panic!("Failed to parse printed SQL: {printed}, error: {e}"));
		let mut s1 = stmt;
		let mut s2 = stmt2;
		s1.normalize_spans();
		s2.normalize_spans();
		assert_eq!(s1, s2, "Mismatch on round-trip for: {sql}");
	}
}

#[test]
fn test_round_trip_wide_integer_literals() {
	for sql in [
		"SELECT 10000000000000000000",
		"SELECT 9223372036854775808, 123456789012345678901234567890",
		"SELECT -9223372036854775808",
		"SELECT `id` FROM `ledger` WHERE `amount` > -9223372036854775808",
		"SELECT `id` FROM `ledger` WHERE `amount` - -9223372036854775808 > 10000000000000000000",
		"SELECT - -9223372036854775808",
		"CREATE TABLE post (id INT PRIMARY KEY, author INT NOT NULL, CONSTRAINT fk_rev FOREIGN KEY (author) REFERENCES person (id) ON DELETE SET NULL ON UPDATE CASCADE)",
		"CREATE TABLE post (id INT PRIMARY KEY, author INT NOT NULL, FOREIGN KEY (author) REFERENCES person)",
		"ALTER TABLE post ADD FOREIGN KEY (author) REFERENCES person (id) ON DELETE CASCADE",
		"ALTER TABLE post ADD CONSTRAINT fk_author FOREIGN KEY (author) REFERENCES person (id) ON DELETE NO ACTION",
		"ALTER TABLE post DROP FOREIGN KEY fk_author, DROP CONSTRAINT post_author_fkey",
	] {
		let mut s1 = parse_statement(sql).unwrap();
		let printed = s1.to_mysql_string();
		let mut s2 = parse_statement(&printed)
			.unwrap_or_else(|e| panic!("failed to reparse '{printed}' (original '{sql}'): {e}"));
		s1.normalize_spans();
		s2.normalize_spans();
		assert_eq!(s1, s2, "{sql}");
	}
}

#[test]
fn test_round_trip_natural_join() {
	for sql in [
		"SELECT * FROM `a` NATURAL JOIN `b`",
		"SELECT * FROM `a` NATURAL INNER JOIN `b`",
		"SELECT * FROM `a` NATURAL LEFT JOIN `b`",
		"SELECT * FROM `a` NATURAL LEFT OUTER JOIN `b`",
		"SELECT * FROM `a` NATURAL RIGHT JOIN `b` NATURAL JOIN `c`",
	] {
		let stmt = parse_statement(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
		let printed = stmt.to_mysql_string();
		assert!(printed.contains("NATURAL"), "{printed}");
		let stmt2 = parse_statement(&printed).unwrap();
		let mut s1 = stmt;
		let mut s2 = stmt2;
		s1.normalize_spans();
		s2.normalize_spans();
		assert_eq!(s1, s2, "{sql}");
	}
	// NATURAL names no condition: an ON or USING after it is not part of the join.
	assert!(parse_statement("SELECT * FROM `a` NATURAL JOIN `b` ON a.id = b.id").is_err());
	assert!(parse_statement("SELECT * FROM `a` NATURAL JOIN `b` USING (id)").is_err());
	assert!(parse_statement("SELECT * FROM `a` NATURAL CROSS JOIN `b`").is_err());
}
