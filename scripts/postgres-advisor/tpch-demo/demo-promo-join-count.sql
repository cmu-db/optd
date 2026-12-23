SELECT COUNT(*)
FROM lineitem JOIN part ON l_partkey = p_partkey
WHERE p_type LIKE 'PROMO%';
