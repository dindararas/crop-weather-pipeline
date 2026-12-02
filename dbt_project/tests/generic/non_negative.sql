-- non negative test for temperature and precipitation
{% test non_negative(model, column_name) %}

SELECT *
FROM {{model}}
WHERE {{column_name}} < 0 
{% endtest %}