-- Parte do db/roles.sql do pay-platform que o pay-ledger-ms usa. Os testes e o CI rodam isto como
-- superusuário num PostgreSQL vazio; depois o serviço entra como pay_ledger e migra o esquema ledger.
CREATE ROLE pay_ledger LOGIN;
CREATE SCHEMA ledger AUTHORIZATION pay_ledger;
ALTER ROLE pay_ledger SET search_path = ledger;
