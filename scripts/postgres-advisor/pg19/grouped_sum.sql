SELECT region, SUM(amount) AS total
FROM orders
WHERE amount > 100
GROUP BY region;
