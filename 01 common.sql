use role sysadmin;
use warehouse compute_wh;

create database datavault_demo;

create or replace schema datavault_demo.l00_stg comment = 'schema for staging area objectss';
create or replace schema datavault_demo.l10_rdv comment = 'schema for raw data vault objects';
create or replace schema datavault_demo.l20_bdv comment = 'schema for business data vault objects';
create or replace schema datavault_demo.l30_id comment = 'schema for information delivery objects';


use schema datavault_demo.l00_stg;
create or replace stage customer_data file_format = (type = json);
create or replace stage orders_data file_format = (type = csv);



--load data
copy into @customer_data
from(
    select object_construct(*) from snowflake_sample_data.tpch_sf10.customer limit 10
    )
include_query_id = True;


copy into @orders_data
from(
    select * from snowflake_sample_data.tpch_sf10.orders limit 100
)
include_query_id = True;



create or replace table stg_customer(
raw_json            variant,
filename            string  not null,
file_row_seq        number  not null,
ldts                string  not null,
rscr                string  not null
);

create or replace table stg_orders
(
o_orderkey          number,
o_custkey           number,
o_orderstatus       string,
o_totalprice        number,
o_orderdate         date,
o_orderpriority     string,
o_clerk             string,
o_shippriority      number,
o_comment           string,
filename            string  not null,
file_row_seq        number  not null,
ldts                string  not null,
rscr                string  not null
);

create or replace pipe stg_orders_pp
as
copy into stg_orders
from
(
select $1, $2, $3, $4, $5, $6, $7, $8, $9,
    metadata$filename,
    metadata$file_row_number,
    current_timestamp(),
    'Orders System'
from @orders_data
);

create or replace pipe stg_customer_pp
as
copy into stg_customer
from
(
select $1,
    metadata$filename,
    metadata$file_row_number,
    current_timestamp(),
    'Customers System'
from @customer_data
);


--create stream on stage layer tables to capture changes in the table
create or replace stream stg_customer_stream on table stg_customer;
create or replace stream stg_orders_stream on table stg_orders;

--manually triger snowpipe to ingest data from internal stage file to stage tables
alter pipe stg_customer_pp refresh;
alter pipe stg_orders_pp refresh;


--create data vault structure

    --create hub tables for customers and orders
create or replace table hub_customer(
sha1_hub_customer   binary  not null,
c_custkey           number  not null,
ldts                timestamp not null,
rscr                string  not null,

constraint pk_hub_customer  primary key(sha1_hub_customer)
)

;

create or replace table hub_order(
sha1_hub_order      binary   not null,
o_orderkey          number   not null,
ldts                timestamp not null,
rscr                string    not null,

constraint pk_hub_order     primary key(sha1_hub_order)
);

    --create satellite tables for customer and order
create or replace table sat_customer
(
sha1_hub_customer       binary      not null,
ldts                    timestamp  not null,
c_name                  string,
c_address               string,
c_phone                 string,
c_acctbal               number,
c_mktsegment            string,
c_comment               string,
nationcode              number,
hash_diff               binary      not null,
rscr                    string      not null,

constraint pk_sat_customer      primary key(sha1_hub_customer, ldts),
constraint fk_sat_customer      foreign key(sha1_hub_customer) references hub_customer
);

create or replace table sat_order
(
sha1_hub_order          binary      not null,
ldts                    timestamp   not null,
o_orderstatus           string,
o_totalprice            number,
o_orderdate             date,
o_orderpriority         string,
o_clerk                 string,
o_shippriority          number,
o_comment               string,
hash_diff               binary      not null,
rscr                    string      not null,
constraint  pk_sat_order    primary key(sha1_hub_order, ldts),
constraint  fk_sat_order    foreign key(sha1_hub_order) references hub_order
);



    --create link table 
create or replace table link_customer_order
(
sha1_lnk_customer_order     binary      not null,
sha1_hub_customer           binary,
sha1_hub_order              binary,
ldts                        timestamp    not null,
rscr                        string       NOT NULL,

constraint pk_link_customer_order   primary key(sha1_lnk_customer_order),
constraint fk1_link_customer_order  foreign key(sha1_hub_customer) references hub_customer,
constraint fk2_link_customer_order  foreign key(sha1_hub_order) references hub_order
);

--connecting the source data layer to the raw data vault
create or replace task customer_stream_task
    warehouse = compute_wh
    schedule = '1 hour'
when system$stream_has_data('datavault_demo.l00_stg.stg_customer_stream')
as
insert all
when (select count(1) from hub_customer tgt where tgt.sha1_hub_customer = src_sha1_hub_customer) = 0
then into hub_customer
(sha1_hub_customer,
c_custkey,
ldts,
rscr)
values(
src_sha1_hub_customer,
src_c_custkey,
src_ldts,
src_rscr
)
when (select count(1) from sat_customer tgt where tgt.sha1_hub_customer = src_sha1_hub_customer and tgt.hash_diff = src_customer_hash_diff) = 0
then into sat_customer
(
sha1_hub_customer,
ldts,
c_name,
c_address,
c_phone,
c_acctbal,
c_mktsegment,
c_comment,
nationcode,
hash_diff,
rscr)
values(
src_sha1_hub_customer,
src_ldts,
src_c_name,
src_c_address,
src_c_phone,
src_c_acctbal,
src_c_mktsegment,
src_c_comment,
src_nationcode,
src_customer_hash_diff,
src_rscr);