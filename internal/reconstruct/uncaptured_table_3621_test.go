package reconstruct

import "testing"

func TestUncapturedDefinition_3621(t *testing.T) {
	const noKey, notInnoDB = "it has no primary key", "it is not on InnoDB"
	for _, tc := range []struct{ name, sql, want string }{
		{"no definition", "", ""},
		{"blank", " \n", ""},
		{"key and InnoDB", "CREATE TABLE `t` (\n  `id` int NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB", ""},
		{"key on the column, lower case", "create table t (id int primary key) engine=innodb", ""},
		{"key, no engine written", "CREATE TABLE `t` (`id` int, PRIMARY KEY (`id`))", ""},
		{"no key", "CREATE TABLE `t` (\n  `a` int\n) ENGINE=InnoDB", noKey},
		{"a unique index that stands for the key", "CREATE TABLE `t` (\n  `a` int NOT NULL,\n  UNIQUE KEY `a` (`a`)\n) ENGINE=InnoDB", ""},
		{"the same, two columns, descending", "CREATE TABLE `t` (\n  `a` int NOT NULL,\n  `v` varchar(99) NOT NULL,\n  UNIQUE KEY `a` (`a` DESC,`v`) USING BTREE\n) ENGINE=InnoDB", ""},
		{"a unique index on a column that accepts NULL", "CREATE TABLE `t` (\n  `a` int NOT NULL,\n  `b` int DEFAULT NULL,\n  UNIQUE KEY `x` (`a`,`b`)\n) ENGINE=InnoDB", noKey},
		{"one of each", "CREATE TABLE `t` (\n  `a` int NOT NULL,\n  `b` int DEFAULT NULL,\n  UNIQUE KEY `b` (`b`),\n  UNIQUE KEY `a` (`a`)\n) ENGINE=InnoDB", ""},
		{"a unique index on a prefix", "CREATE TABLE `t` (\n  `v` varchar(99) NOT NULL,\n  UNIQUE KEY `v` (`v`(10))\n) ENGINE=InnoDB", noKey},
		{"a unique index on an expression", "CREATE TABLE `t` (\n  `a` int NOT NULL,\n  UNIQUE KEY `e` ((`a` + 1))\n) ENGINE=InnoDB", noKey},
		{"a name in other capitals", "CREATE TABLE `t` (\n  `b` int DEFAULT NULL,\n  UNIQUE KEY `b` (`B`)\n) ENGINE=InnoDB", noKey},
		{"not null only in a comment", "CREATE TABLE `t` (\n  `b` int DEFAULT NULL COMMENT 'not null',\n  UNIQUE KEY `b` (`b`)\n) ENGINE=InnoDB", noKey},
		{"the word unique in a comment", "CREATE TABLE `t` (\n  `b` int DEFAULT NULL COMMENT 'unique',\n  KEY `b` (`b`)\n) ENGINE=InnoDB", noKey},
		{"not null only in a generated column's expression", "CREATE TABLE `t` (\n  `x` int DEFAULT NULL,\n  `g` int GENERATED ALWAYS AS (if((`x` is not null),1,NULL)) STORED,\n  UNIQUE KEY `g` (`g`)\n) ENGINE=InnoDB", noKey},
		{"a generated column that is not null", "CREATE TABLE `t` (\n  `x` int DEFAULT NULL,\n  `g` int GENERATED ALWAYS AS (ifnull(`x`,(1))) STORED NOT NULL,\n  UNIQUE KEY `g` (`g`)\n) ENGINE=InnoDB", ""},
		{"unique written on the column", "CREATE TABLE t (a int NOT NULL UNIQUE)", ""},
		{"the words in a comment", "CREATE TABLE `t` (\n  `a` int COMMENT 'it''s the primary key'\n) ENGINE=InnoDB", noKey},
		{"the words after an escaped quote", `CREATE TABLE t (a varchar(9) DEFAULT 'x\'' COMMENT 'primary key') ENGINE=InnoDB`, noKey},
		{"the words in a name", "CREATE TABLE `t` (\n  `primary key` int\n) ENGINE=InnoDB", noKey},
		{"another engine", "CREATE TABLE `t` (`id` int, PRIMARY KEY (`id`)) ENGINE=MyISAM", notInnoDB},
		{"another engine in a comment", "CREATE TABLE `t` (`id` int COMMENT 'ENGINE=MyISAM', PRIMARY KEY (`id`)) ENGINE=InnoDB", ""},
		{"partitions", "CREATE TABLE `t` (`id` int, PRIMARY KEY (`id`)) ENGINE=InnoDB\n/*!50100 PARTITION BY HASH (`id`)\n(PARTITION p0 ENGINE = InnoDB) */", ""},
	} {
		if got := UncapturedDefinition(tc.sql); got != tc.want {
			t.Errorf("%s: got %q, want %q", tc.name, got, tc.want)
		}
	}
}
