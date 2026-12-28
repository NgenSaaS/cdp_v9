-- The change-data-capture tests (E38-2) read the binary log as the test account.
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'platform'@'%';
