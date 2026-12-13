


--CREATE WIDGET TEXT env DEFAULT 'dev';
--CREATE WIDGET TEXT catalog DEFAULT 'main';

CREATE OR REFRESH streaming TABLE IDENTIFIER('${catalog}_${env}.silver.fact_cust_reviews')
(
  constraint valid_sentiment expect (sentiment in ('positive', 'neutral', 'negative')) on violation drop row,
  constraint valid_rating expect (rating > 0) on violation drop row
)
COMMENT 'customer reviews'
TBLPROPERTIES (
  'quality' = 'silver',
  'layer' = 'silver',
  'delta.enableChangeDataFeed' = 'true',
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact' = 'true',
  'enable_auto_cluster' = 'true'
)

as 

with ai_model_output as
(
select *,
       ai_query(
        'system.ai.gpt-oss-20b',
        concat(
            'Analyze the following review and return only a valid JSON object with this exact structure: ',
            '{"sentiment": "<positive/neutral/negative>",',
            '"issue_delivery":<true/false>,',
            '"issue_delivery_reason":"<reason or empty string>",',
            '"issue_food_quality":<true/false>,',
            '"issue_food_quality_reason":"<reason or empty string>",',
            '"issue_pricing":<true/false>,',
            '"issue_pricing_reason":"<reason or empty string>",',
            '"issue_portion_size":<true/false>,',
            '"issue_portion_size_reason":"<reason or empty string>"}.',
            'Rules: sentiment must be exactly one of: positive, neutral, negative. ',
            'Each issue field is true/false only. ',
            'Each reason field should contain a brief explanantion if the issue is true, otherwise empty string. ',
            'Review text: ', review_text
        ) 
            
        
       )  as analysis_json
  from STREAM(${catalog}_${env}.bronze.customer_reviews)
  )

select  review_id,
        order_id,
        customer_id,
        restaurant_id,
        rating,
        review_text,
        analysis_json,
        get_json_object(analysis_json, '$.sentiment') as sentiment,
        get_json_object(analysis_json, '$.issue_delivery') as issue_delivery,
        get_json_object(analysis_json, '$.issue_delivery_reason') as issue_delivery_reason,
        get_json_object(analysis_json, '$.issue_food_quality') as issue_food_quality,
        get_json_object(analysis_json, '$.issue_food_quality_reason') as issue_food_quality_reason,
        get_json_object(analysis_json,'$.issue_pricing') as issue_pricing,
        get_json_object(analysis_json, '$.issue_pricing_reason') as issue_pricing_reason,
        get_json_object(analysis_json, '$.issue_portion_size') as issue_portion_size,
        get_json_object(analysis_json,'$.issue_portion_size_reason') as issue_portion_size_reason,
        review_timestamp
  
  from ai_model_output