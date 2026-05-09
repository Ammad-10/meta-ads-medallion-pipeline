--
-- PostgreSQL database dump
--


-- Dumped from database version 16.13
-- Dumped by pg_dump version 18.3

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET transaction_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

--
-- Name: gold; Type: SCHEMA; Schema: -; Owner: pipeline_user
--

CREATE SCHEMA gold;


ALTER SCHEMA gold OWNER TO pipeline_user;

SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: dim_ad; Type: TABLE; Schema: gold; Owner: pipeline_user
--

CREATE TABLE gold.dim_ad (
    ad_sk bigint NOT NULL,
    tenant_sk bigint NOT NULL,
    platform_sk bigint NOT NULL,
    ad_account_sk bigint,
    campaign_sk bigint,
    ad_group_sk bigint,
    platform_ad_id text NOT NULL,
    ad_name text,
    ad_status text,
    creative_id text,
    creative_name text,
    effective_from timestamp with time zone DEFAULT now() NOT NULL,
    effective_to timestamp with time zone,
    is_current boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    meta_body_text text,
    meta_headline text,
    meta_link_url text,
    meta_creative_type text,
    meta_object_type text,
    meta_call_to_action text,
    preview_url text
);


ALTER TABLE gold.dim_ad OWNER TO pipeline_user;

--
-- Name: dim_ad_account; Type: TABLE; Schema: gold; Owner: pipeline_user
--

CREATE TABLE gold.dim_ad_account (
    ad_account_sk bigint NOT NULL,
    tenant_sk bigint NOT NULL,
    platform_sk bigint NOT NULL,
    platform_account_id text NOT NULL,
    account_name text,
    account_currency text,
    account_status text,
    effective_from timestamp with time zone DEFAULT now() NOT NULL,
    effective_to timestamp with time zone,
    is_current boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


ALTER TABLE gold.dim_ad_account OWNER TO pipeline_user;

--
-- Name: dim_ad_account_ad_account_sk_seq; Type: SEQUENCE; Schema: gold; Owner: pipeline_user
--

CREATE SEQUENCE gold.dim_ad_account_ad_account_sk_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE gold.dim_ad_account_ad_account_sk_seq OWNER TO pipeline_user;

--
-- Name: dim_ad_account_ad_account_sk_seq; Type: SEQUENCE OWNED BY; Schema: gold; Owner: pipeline_user
--

ALTER SEQUENCE gold.dim_ad_account_ad_account_sk_seq OWNED BY gold.dim_ad_account.ad_account_sk;


--
-- Name: dim_ad_ad_sk_seq; Type: SEQUENCE; Schema: gold; Owner: pipeline_user
--

CREATE SEQUENCE gold.dim_ad_ad_sk_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE gold.dim_ad_ad_sk_seq OWNER TO pipeline_user;

--
-- Name: dim_ad_ad_sk_seq; Type: SEQUENCE OWNED BY; Schema: gold; Owner: pipeline_user
--

ALTER SEQUENCE gold.dim_ad_ad_sk_seq OWNED BY gold.dim_ad.ad_sk;


--
-- Name: dim_ad_group; Type: TABLE; Schema: gold; Owner: pipeline_user
--

CREATE TABLE gold.dim_ad_group (
    ad_group_sk bigint NOT NULL,
    tenant_sk bigint NOT NULL,
    platform_sk bigint NOT NULL,
    ad_account_sk bigint,
    campaign_sk bigint,
    platform_ad_group_id text NOT NULL,
    ad_group_name text,
    ad_group_status text,
    targeting_json text,
    effective_from timestamp with time zone DEFAULT now() NOT NULL,
    effective_to timestamp with time zone,
    is_current boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    daily_budget_local numeric(18,6),
    bid_amount_local numeric(18,6),
    meta_optimization_goal text,
    meta_billing_event text,
    meta_attribution_setting text,
    meta_targeting_age_min integer,
    meta_targeting_age_max integer,
    meta_targeting_geo_json text,
    meta_destination_type text
);


ALTER TABLE gold.dim_ad_group OWNER TO pipeline_user;

--
-- Name: dim_ad_group_ad_group_sk_seq; Type: SEQUENCE; Schema: gold; Owner: pipeline_user
--

CREATE SEQUENCE gold.dim_ad_group_ad_group_sk_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE gold.dim_ad_group_ad_group_sk_seq OWNER TO pipeline_user;

--
-- Name: dim_ad_group_ad_group_sk_seq; Type: SEQUENCE OWNED BY; Schema: gold; Owner: pipeline_user
--

ALTER SEQUENCE gold.dim_ad_group_ad_group_sk_seq OWNED BY gold.dim_ad_group.ad_group_sk;


--
-- Name: dim_campaign; Type: TABLE; Schema: gold; Owner: pipeline_user
--

CREATE TABLE gold.dim_campaign (
    campaign_sk bigint NOT NULL,
    tenant_sk bigint NOT NULL,
    platform_sk bigint NOT NULL,
    ad_account_sk bigint,
    platform_campaign_id text NOT NULL,
    campaign_name text,
    campaign_status text,
    objective text,
    effective_from timestamp with time zone DEFAULT now() NOT NULL,
    effective_to timestamp with time zone,
    is_current boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    buying_type text,
    meta_bid_strategy text,
    meta_campaign_type text,
    daily_budget_local numeric(18,6),
    lifetime_budget_local numeric(18,6),
    start_date date,
    end_date date,
    campaign_objective text
);


ALTER TABLE gold.dim_campaign OWNER TO pipeline_user;

--
-- Name: dim_campaign_campaign_sk_seq; Type: SEQUENCE; Schema: gold; Owner: pipeline_user
--

CREATE SEQUENCE gold.dim_campaign_campaign_sk_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE gold.dim_campaign_campaign_sk_seq OWNER TO pipeline_user;

--
-- Name: dim_campaign_campaign_sk_seq; Type: SEQUENCE OWNED BY; Schema: gold; Owner: pipeline_user
--

ALTER SEQUENCE gold.dim_campaign_campaign_sk_seq OWNED BY gold.dim_campaign.campaign_sk;


--
-- Name: dim_date; Type: TABLE; Schema: gold; Owner: pipeline_user
--

CREATE TABLE gold.dim_date (
    date_sk integer NOT NULL,
    full_date date NOT NULL,
    year smallint NOT NULL,
    quarter smallint NOT NULL,
    month smallint NOT NULL,
    day smallint NOT NULL,
    day_of_week smallint NOT NULL,
    is_weekend boolean NOT NULL
);


ALTER TABLE gold.dim_date OWNER TO pipeline_user;

--
-- Name: dim_geo; Type: TABLE; Schema: gold; Owner: pipeline_user
--

CREATE TABLE gold.dim_geo (
    geo_sk bigint NOT NULL,
    country_code text,
    country_name text,
    region_name text,
    city_name text,
    dma_name text,
    normalized_geo_key text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


ALTER TABLE gold.dim_geo OWNER TO pipeline_user;

--
-- Name: dim_geo_geo_sk_seq; Type: SEQUENCE; Schema: gold; Owner: pipeline_user
--

CREATE SEQUENCE gold.dim_geo_geo_sk_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE gold.dim_geo_geo_sk_seq OWNER TO pipeline_user;

--
-- Name: dim_geo_geo_sk_seq; Type: SEQUENCE OWNED BY; Schema: gold; Owner: pipeline_user
--

ALTER SEQUENCE gold.dim_geo_geo_sk_seq OWNED BY gold.dim_geo.geo_sk;


--
-- Name: dim_hour; Type: TABLE; Schema: gold; Owner: pipeline_user
--

CREATE TABLE gold.dim_hour (
    hour_sk smallint NOT NULL,
    hour_of_day smallint NOT NULL,
    hour_label text NOT NULL
);


ALTER TABLE gold.dim_hour OWNER TO pipeline_user;

--
-- Name: dim_platform; Type: TABLE; Schema: gold; Owner: pipeline_user
--

CREATE TABLE gold.dim_platform (
    platform_sk bigint NOT NULL,
    platform_code text NOT NULL,
    platform_name text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


ALTER TABLE gold.dim_platform OWNER TO pipeline_user;

--
-- Name: dim_platform_platform_sk_seq; Type: SEQUENCE; Schema: gold; Owner: pipeline_user
--

CREATE SEQUENCE gold.dim_platform_platform_sk_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE gold.dim_platform_platform_sk_seq OWNER TO pipeline_user;

--
-- Name: dim_platform_platform_sk_seq; Type: SEQUENCE OWNED BY; Schema: gold; Owner: pipeline_user
--

ALTER SEQUENCE gold.dim_platform_platform_sk_seq OWNED BY gold.dim_platform.platform_sk;


--
-- Name: dim_tenant; Type: TABLE; Schema: gold; Owner: pipeline_user
--

CREATE TABLE gold.dim_tenant (
    tenant_sk bigint NOT NULL,
    tenant_id text NOT NULL,
    tenant_name text,
    is_active boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


ALTER TABLE gold.dim_tenant OWNER TO pipeline_user;

--
-- Name: dim_tenant_tenant_sk_seq; Type: SEQUENCE; Schema: gold; Owner: pipeline_user
--

CREATE SEQUENCE gold.dim_tenant_tenant_sk_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE gold.dim_tenant_tenant_sk_seq OWNER TO pipeline_user;

--
-- Name: dim_tenant_tenant_sk_seq; Type: SEQUENCE OWNED BY; Schema: gold; Owner: pipeline_user
--

ALTER SEQUENCE gold.dim_tenant_tenant_sk_seq OWNED BY gold.dim_tenant.tenant_sk;


--
-- Name: etl_load_log; Type: TABLE; Schema: gold; Owner: pipeline_user
--

CREATE TABLE gold.etl_load_log (
    etl_load_log_sk bigint NOT NULL,
    pipeline_name text NOT NULL,
    phase_name text NOT NULL,
    batch_id text NOT NULL,
    source_window_start date,
    source_window_end date,
    started_at timestamp with time zone DEFAULT now() NOT NULL,
    completed_at timestamp with time zone,
    status text NOT NULL,
    inserted_rows bigint,
    updated_rows bigint,
    message text
);


ALTER TABLE gold.etl_load_log OWNER TO pipeline_user;

--
-- Name: etl_load_log_etl_load_log_sk_seq; Type: SEQUENCE; Schema: gold; Owner: pipeline_user
--

CREATE SEQUENCE gold.etl_load_log_etl_load_log_sk_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE gold.etl_load_log_etl_load_log_sk_seq OWNER TO pipeline_user;

--
-- Name: etl_load_log_etl_load_log_sk_seq; Type: SEQUENCE OWNED BY; Schema: gold; Owner: pipeline_user
--

ALTER SEQUENCE gold.etl_load_log_etl_load_log_sk_seq OWNED BY gold.etl_load_log.etl_load_log_sk;


--
-- Name: fact_ad_daily_performance; Type: TABLE; Schema: gold; Owner: pipeline_user
--

CREATE TABLE gold.fact_ad_daily_performance (
    fact_ad_daily_sk bigint NOT NULL,
    tenant_sk bigint NOT NULL,
    platform_sk bigint NOT NULL,
    date_sk integer NOT NULL,
    ad_account_sk bigint,
    campaign_sk bigint,
    ad_group_sk bigint,
    ad_sk bigint NOT NULL,
    impressions bigint,
    clicks bigint,
    reach bigint,
    frequency double precision,
    spend_local numeric(18,6),
    conversions double precision,
    conversion_value_local numeric(18,6),
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    video_views numeric(18,6) DEFAULT 0,
    meta_purchases numeric(18,6) DEFAULT 0,
    meta_leads numeric(18,6) DEFAULT 0,
    meta_add_to_carts numeric(18,6) DEFAULT 0,
    meta_initiate_checkouts numeric(18,6) DEFAULT 0,
    outbound_clicks numeric(18,6) DEFAULT 0
);


ALTER TABLE gold.fact_ad_daily_performance OWNER TO pipeline_user;

--
-- Name: fact_ad_daily_performance_fact_ad_daily_sk_seq; Type: SEQUENCE; Schema: gold; Owner: pipeline_user
--

CREATE SEQUENCE gold.fact_ad_daily_performance_fact_ad_daily_sk_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE gold.fact_ad_daily_performance_fact_ad_daily_sk_seq OWNER TO pipeline_user;

--
-- Name: fact_ad_daily_performance_fact_ad_daily_sk_seq; Type: SEQUENCE OWNED BY; Schema: gold; Owner: pipeline_user
--

ALTER SEQUENCE gold.fact_ad_daily_performance_fact_ad_daily_sk_seq OWNED BY gold.fact_ad_daily_performance.fact_ad_daily_sk;


--
-- Name: fact_ad_group_daily_device_performance; Type: TABLE; Schema: gold; Owner: pipeline_user
--

CREATE TABLE gold.fact_ad_group_daily_device_performance (
    fact_ad_group_daily_device_sk bigint NOT NULL,
    tenant_sk bigint NOT NULL,
    platform_sk bigint NOT NULL,
    date_sk integer NOT NULL,
    ad_account_sk bigint,
    campaign_sk bigint,
    ad_group_sk bigint NOT NULL,
    device_type text NOT NULL,
    impressions bigint,
    clicks bigint,
    reach bigint,
    frequency double precision,
    spend_local numeric(18,6),
    conversions double precision,
    conversion_value_local numeric(18,6),
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    video_views numeric(18,6) DEFAULT 0,
    meta_purchases numeric(18,6) DEFAULT 0,
    meta_leads numeric(18,6) DEFAULT 0,
    meta_add_to_carts numeric(18,6) DEFAULT 0,
    meta_initiate_checkouts numeric(18,6) DEFAULT 0,
    outbound_clicks numeric(18,6) DEFAULT 0
);


ALTER TABLE gold.fact_ad_group_daily_device_performance OWNER TO pipeline_user;

--
-- Name: fact_ad_group_daily_device_pe_fact_ad_group_daily_device_sk_seq; Type: SEQUENCE; Schema: gold; Owner: pipeline_user
--

CREATE SEQUENCE gold.fact_ad_group_daily_device_pe_fact_ad_group_daily_device_sk_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE gold.fact_ad_group_daily_device_pe_fact_ad_group_daily_device_sk_seq OWNER TO pipeline_user;

--
-- Name: fact_ad_group_daily_device_pe_fact_ad_group_daily_device_sk_seq; Type: SEQUENCE OWNED BY; Schema: gold; Owner: pipeline_user
--

ALTER SEQUENCE gold.fact_ad_group_daily_device_pe_fact_ad_group_daily_device_sk_seq OWNED BY gold.fact_ad_group_daily_device_performance.fact_ad_group_daily_device_sk;


--
-- Name: fact_ad_group_daily_performance_consolidated; Type: TABLE; Schema: gold; Owner: pipeline_user
--

CREATE TABLE gold.fact_ad_group_daily_performance_consolidated (
    fact_ad_group_daily_consolidated_sk bigint NOT NULL,
    tenant_sk bigint NOT NULL,
    platform_sk bigint NOT NULL,
    date_sk integer NOT NULL,
    ad_account_sk bigint,
    campaign_sk bigint,
    ad_group_sk bigint NOT NULL,
    geo_sk bigint,
    reporting_scope text NOT NULL,
    impressions bigint,
    clicks bigint,
    reach bigint,
    frequency double precision,
    spend_local numeric(18,6),
    conversions double precision,
    conversion_value_local numeric(18,6),
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    meta_purchases numeric(18,6),
    meta_leads numeric(18,6),
    meta_add_to_carts numeric(18,6),
    meta_initiate_checkouts numeric(18,6),
    meta_purchase_value_usd numeric(18,6),
    video_views numeric(18,6),
    CONSTRAINT fact_ad_group_daily_performance_consolida_reporting_scope_check CHECK ((reporting_scope = ANY (ARRAY['TOTAL'::text, 'GEO'::text]))),
    CONSTRAINT fact_ad_group_daily_performance_consolidated_check CHECK ((((reporting_scope = 'TOTAL'::text) AND (geo_sk IS NULL)) OR ((reporting_scope = 'GEO'::text) AND (geo_sk IS NOT NULL))))
);


ALTER TABLE gold.fact_ad_group_daily_performance_consolidated OWNER TO pipeline_user;

--
-- Name: fact_ad_group_daily_performan_fact_ad_group_daily_consolida_seq; Type: SEQUENCE; Schema: gold; Owner: pipeline_user
--

CREATE SEQUENCE gold.fact_ad_group_daily_performan_fact_ad_group_daily_consolida_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE gold.fact_ad_group_daily_performan_fact_ad_group_daily_consolida_seq OWNER TO pipeline_user;

--
-- Name: fact_ad_group_daily_performan_fact_ad_group_daily_consolida_seq; Type: SEQUENCE OWNED BY; Schema: gold; Owner: pipeline_user
--

ALTER SEQUENCE gold.fact_ad_group_daily_performan_fact_ad_group_daily_consolida_seq OWNED BY gold.fact_ad_group_daily_performance_consolidated.fact_ad_group_daily_consolidated_sk;


--
-- Name: fact_ad_group_hourly_performance; Type: TABLE; Schema: gold; Owner: pipeline_user
--

CREATE TABLE gold.fact_ad_group_hourly_performance (
    fact_ad_group_hourly_sk bigint NOT NULL,
    tenant_sk bigint NOT NULL,
    platform_sk bigint NOT NULL,
    date_sk integer NOT NULL,
    hour_sk smallint NOT NULL,
    ad_account_sk bigint,
    campaign_sk bigint,
    ad_group_sk bigint NOT NULL,
    impressions bigint,
    clicks bigint,
    reach bigint,
    frequency double precision,
    spend_local numeric(18,6),
    conversions double precision,
    conversion_value_local numeric(18,6),
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


ALTER TABLE gold.fact_ad_group_hourly_performance OWNER TO pipeline_user;

--
-- Name: fact_ad_group_hourly_performance_fact_ad_group_hourly_sk_seq; Type: SEQUENCE; Schema: gold; Owner: pipeline_user
--

CREATE SEQUENCE gold.fact_ad_group_hourly_performance_fact_ad_group_hourly_sk_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE gold.fact_ad_group_hourly_performance_fact_ad_group_hourly_sk_seq OWNER TO pipeline_user;

--
-- Name: fact_ad_group_hourly_performance_fact_ad_group_hourly_sk_seq; Type: SEQUENCE OWNED BY; Schema: gold; Owner: pipeline_user
--

ALTER SEQUENCE gold.fact_ad_group_hourly_performance_fact_ad_group_hourly_sk_seq OWNED BY gold.fact_ad_group_hourly_performance.fact_ad_group_hourly_sk;


--
-- Name: dim_ad ad_sk; Type: DEFAULT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_ad ALTER COLUMN ad_sk SET DEFAULT nextval('gold.dim_ad_ad_sk_seq'::regclass);


--
-- Name: dim_ad_account ad_account_sk; Type: DEFAULT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_ad_account ALTER COLUMN ad_account_sk SET DEFAULT nextval('gold.dim_ad_account_ad_account_sk_seq'::regclass);


--
-- Name: dim_ad_group ad_group_sk; Type: DEFAULT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_ad_group ALTER COLUMN ad_group_sk SET DEFAULT nextval('gold.dim_ad_group_ad_group_sk_seq'::regclass);


--
-- Name: dim_campaign campaign_sk; Type: DEFAULT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_campaign ALTER COLUMN campaign_sk SET DEFAULT nextval('gold.dim_campaign_campaign_sk_seq'::regclass);


--
-- Name: dim_geo geo_sk; Type: DEFAULT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_geo ALTER COLUMN geo_sk SET DEFAULT nextval('gold.dim_geo_geo_sk_seq'::regclass);


--
-- Name: dim_platform platform_sk; Type: DEFAULT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_platform ALTER COLUMN platform_sk SET DEFAULT nextval('gold.dim_platform_platform_sk_seq'::regclass);


--
-- Name: dim_tenant tenant_sk; Type: DEFAULT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_tenant ALTER COLUMN tenant_sk SET DEFAULT nextval('gold.dim_tenant_tenant_sk_seq'::regclass);


--
-- Name: etl_load_log etl_load_log_sk; Type: DEFAULT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.etl_load_log ALTER COLUMN etl_load_log_sk SET DEFAULT nextval('gold.etl_load_log_etl_load_log_sk_seq'::regclass);


--
-- Name: fact_ad_daily_performance fact_ad_daily_sk; Type: DEFAULT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_daily_performance ALTER COLUMN fact_ad_daily_sk SET DEFAULT nextval('gold.fact_ad_daily_performance_fact_ad_daily_sk_seq'::regclass);


--
-- Name: fact_ad_group_daily_device_performance fact_ad_group_daily_device_sk; Type: DEFAULT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_group_daily_device_performance ALTER COLUMN fact_ad_group_daily_device_sk SET DEFAULT nextval('gold.fact_ad_group_daily_device_pe_fact_ad_group_daily_device_sk_seq'::regclass);


--
-- Name: fact_ad_group_daily_performance_consolidated fact_ad_group_daily_consolidated_sk; Type: DEFAULT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_group_daily_performance_consolidated ALTER COLUMN fact_ad_group_daily_consolidated_sk SET DEFAULT nextval('gold.fact_ad_group_daily_performan_fact_ad_group_daily_consolida_seq'::regclass);


--
-- Name: fact_ad_group_hourly_performance fact_ad_group_hourly_sk; Type: DEFAULT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_group_hourly_performance ALTER COLUMN fact_ad_group_hourly_sk SET DEFAULT nextval('gold.fact_ad_group_hourly_performance_fact_ad_group_hourly_sk_seq'::regclass);


--
-- Name: dim_ad_account dim_ad_account_pkey; Type: CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_ad_account
    ADD CONSTRAINT dim_ad_account_pkey PRIMARY KEY (ad_account_sk);


--
-- Name: dim_ad_account dim_ad_account_tenant_sk_platform_sk_platform_account_id_ef_key; Type: CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_ad_account
    ADD CONSTRAINT dim_ad_account_tenant_sk_platform_sk_platform_account_id_ef_key UNIQUE (tenant_sk, platform_sk, platform_account_id, effective_from);


--
-- Name: dim_ad_group dim_ad_group_pkey; Type: CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_ad_group
    ADD CONSTRAINT dim_ad_group_pkey PRIMARY KEY (ad_group_sk);


--
-- Name: dim_ad_group dim_ad_group_tenant_sk_platform_sk_platform_ad_group_id_eff_key; Type: CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_ad_group
    ADD CONSTRAINT dim_ad_group_tenant_sk_platform_sk_platform_ad_group_id_eff_key UNIQUE (tenant_sk, platform_sk, platform_ad_group_id, effective_from);


--
-- Name: dim_ad dim_ad_pkey; Type: CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_ad
    ADD CONSTRAINT dim_ad_pkey PRIMARY KEY (ad_sk);


--
-- Name: dim_ad dim_ad_tenant_sk_platform_sk_platform_ad_id_effective_from_key; Type: CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_ad
    ADD CONSTRAINT dim_ad_tenant_sk_platform_sk_platform_ad_id_effective_from_key UNIQUE (tenant_sk, platform_sk, platform_ad_id, effective_from);


--
-- Name: dim_campaign dim_campaign_pkey; Type: CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_campaign
    ADD CONSTRAINT dim_campaign_pkey PRIMARY KEY (campaign_sk);


--
-- Name: dim_campaign dim_campaign_tenant_sk_platform_sk_platform_campaign_id_eff_key; Type: CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_campaign
    ADD CONSTRAINT dim_campaign_tenant_sk_platform_sk_platform_campaign_id_eff_key UNIQUE (tenant_sk, platform_sk, platform_campaign_id, effective_from);


--
-- Name: dim_date dim_date_full_date_key; Type: CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_date
    ADD CONSTRAINT dim_date_full_date_key UNIQUE (full_date);


--
-- Name: dim_date dim_date_pkey; Type: CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_date
    ADD CONSTRAINT dim_date_pkey PRIMARY KEY (date_sk);


--
-- Name: dim_geo dim_geo_normalized_geo_key_key; Type: CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_geo
    ADD CONSTRAINT dim_geo_normalized_geo_key_key UNIQUE (normalized_geo_key);


--
-- Name: dim_geo dim_geo_pkey; Type: CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_geo
    ADD CONSTRAINT dim_geo_pkey PRIMARY KEY (geo_sk);


--
-- Name: dim_hour dim_hour_hour_of_day_key; Type: CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_hour
    ADD CONSTRAINT dim_hour_hour_of_day_key UNIQUE (hour_of_day);


--
-- Name: dim_hour dim_hour_pkey; Type: CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_hour
    ADD CONSTRAINT dim_hour_pkey PRIMARY KEY (hour_sk);


--
-- Name: dim_platform dim_platform_pkey; Type: CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_platform
    ADD CONSTRAINT dim_platform_pkey PRIMARY KEY (platform_sk);


--
-- Name: dim_platform dim_platform_platform_code_key; Type: CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_platform
    ADD CONSTRAINT dim_platform_platform_code_key UNIQUE (platform_code);


--
-- Name: dim_tenant dim_tenant_pkey; Type: CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_tenant
    ADD CONSTRAINT dim_tenant_pkey PRIMARY KEY (tenant_sk);


--
-- Name: dim_tenant dim_tenant_tenant_id_key; Type: CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_tenant
    ADD CONSTRAINT dim_tenant_tenant_id_key UNIQUE (tenant_id);


--
-- Name: etl_load_log etl_load_log_pkey; Type: CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.etl_load_log
    ADD CONSTRAINT etl_load_log_pkey PRIMARY KEY (etl_load_log_sk);


--
-- Name: fact_ad_daily_performance fact_ad_daily_performance_pkey; Type: CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_daily_performance
    ADD CONSTRAINT fact_ad_daily_performance_pkey PRIMARY KEY (fact_ad_daily_sk);


--
-- Name: fact_ad_daily_performance fact_ad_daily_performance_tenant_sk_platform_sk_date_sk_ad__key; Type: CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_daily_performance
    ADD CONSTRAINT fact_ad_daily_performance_tenant_sk_platform_sk_date_sk_ad__key UNIQUE (tenant_sk, platform_sk, date_sk, ad_sk);


--
-- Name: fact_ad_group_daily_device_performance fact_ad_group_daily_device_pe_tenant_sk_platform_sk_date_sk_key; Type: CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_group_daily_device_performance
    ADD CONSTRAINT fact_ad_group_daily_device_pe_tenant_sk_platform_sk_date_sk_key UNIQUE (tenant_sk, platform_sk, date_sk, ad_group_sk, device_type);


--
-- Name: fact_ad_group_daily_device_performance fact_ad_group_daily_device_performance_pkey; Type: CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_group_daily_device_performance
    ADD CONSTRAINT fact_ad_group_daily_device_performance_pkey PRIMARY KEY (fact_ad_group_daily_device_sk);


--
-- Name: fact_ad_group_daily_performance_consolidated fact_ad_group_daily_performance_consolidated_pkey; Type: CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_group_daily_performance_consolidated
    ADD CONSTRAINT fact_ad_group_daily_performance_consolidated_pkey PRIMARY KEY (fact_ad_group_daily_consolidated_sk);


--
-- Name: fact_ad_group_hourly_performance fact_ad_group_hourly_performa_tenant_sk_platform_sk_date_sk_key; Type: CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_group_hourly_performance
    ADD CONSTRAINT fact_ad_group_hourly_performa_tenant_sk_platform_sk_date_sk_key UNIQUE (tenant_sk, platform_sk, date_sk, hour_sk, ad_group_sk);


--
-- Name: fact_ad_group_hourly_performance fact_ad_group_hourly_performance_pkey; Type: CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_group_hourly_performance
    ADD CONSTRAINT fact_ad_group_hourly_performance_pkey PRIMARY KEY (fact_ad_group_hourly_sk);


--
-- Name: ix_dim_ad_current; Type: INDEX; Schema: gold; Owner: pipeline_user
--

CREATE INDEX ix_dim_ad_current ON gold.dim_ad USING btree (platform_ad_id, is_current);


--
-- Name: ix_dim_ad_group_current; Type: INDEX; Schema: gold; Owner: pipeline_user
--

CREATE INDEX ix_dim_ad_group_current ON gold.dim_ad_group USING btree (platform_ad_group_id, is_current);


--
-- Name: ix_dim_campaign_current; Type: INDEX; Schema: gold; Owner: pipeline_user
--

CREATE INDEX ix_dim_campaign_current ON gold.dim_campaign USING btree (platform_campaign_id, is_current);


--
-- Name: ix_fact_ad_daily_date; Type: INDEX; Schema: gold; Owner: pipeline_user
--

CREATE INDEX ix_fact_ad_daily_date ON gold.fact_ad_daily_performance USING btree (date_sk);


--
-- Name: ix_fact_ad_group_daily_date; Type: INDEX; Schema: gold; Owner: pipeline_user
--

CREATE INDEX ix_fact_ad_group_daily_date ON gold.fact_ad_group_daily_performance_consolidated USING btree (date_sk);


--
-- Name: ix_fact_ad_group_device_date; Type: INDEX; Schema: gold; Owner: pipeline_user
--

CREATE INDEX ix_fact_ad_group_device_date ON gold.fact_ad_group_daily_device_performance USING btree (date_sk);


--
-- Name: ux_fact_ad_group_daily_geo; Type: INDEX; Schema: gold; Owner: pipeline_user
--

CREATE UNIQUE INDEX ux_fact_ad_group_daily_geo ON gold.fact_ad_group_daily_performance_consolidated USING btree (tenant_sk, platform_sk, date_sk, ad_group_sk, reporting_scope, geo_sk) WHERE (reporting_scope = 'GEO'::text);


--
-- Name: ux_fact_ad_group_daily_total; Type: INDEX; Schema: gold; Owner: pipeline_user
--

CREATE UNIQUE INDEX ux_fact_ad_group_daily_total ON gold.fact_ad_group_daily_performance_consolidated USING btree (tenant_sk, platform_sk, date_sk, ad_group_sk, reporting_scope) WHERE (reporting_scope = 'TOTAL'::text);


--
-- Name: dim_ad_account dim_ad_account_platform_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_ad_account
    ADD CONSTRAINT dim_ad_account_platform_sk_fkey FOREIGN KEY (platform_sk) REFERENCES gold.dim_platform(platform_sk);


--
-- Name: dim_ad_account dim_ad_account_tenant_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_ad_account
    ADD CONSTRAINT dim_ad_account_tenant_sk_fkey FOREIGN KEY (tenant_sk) REFERENCES gold.dim_tenant(tenant_sk);


--
-- Name: dim_ad dim_ad_ad_account_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_ad
    ADD CONSTRAINT dim_ad_ad_account_sk_fkey FOREIGN KEY (ad_account_sk) REFERENCES gold.dim_ad_account(ad_account_sk);


--
-- Name: dim_ad dim_ad_ad_group_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_ad
    ADD CONSTRAINT dim_ad_ad_group_sk_fkey FOREIGN KEY (ad_group_sk) REFERENCES gold.dim_ad_group(ad_group_sk);


--
-- Name: dim_ad dim_ad_campaign_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_ad
    ADD CONSTRAINT dim_ad_campaign_sk_fkey FOREIGN KEY (campaign_sk) REFERENCES gold.dim_campaign(campaign_sk);


--
-- Name: dim_ad_group dim_ad_group_ad_account_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_ad_group
    ADD CONSTRAINT dim_ad_group_ad_account_sk_fkey FOREIGN KEY (ad_account_sk) REFERENCES gold.dim_ad_account(ad_account_sk);


--
-- Name: dim_ad_group dim_ad_group_campaign_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_ad_group
    ADD CONSTRAINT dim_ad_group_campaign_sk_fkey FOREIGN KEY (campaign_sk) REFERENCES gold.dim_campaign(campaign_sk);


--
-- Name: dim_ad_group dim_ad_group_platform_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_ad_group
    ADD CONSTRAINT dim_ad_group_platform_sk_fkey FOREIGN KEY (platform_sk) REFERENCES gold.dim_platform(platform_sk);


--
-- Name: dim_ad_group dim_ad_group_tenant_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_ad_group
    ADD CONSTRAINT dim_ad_group_tenant_sk_fkey FOREIGN KEY (tenant_sk) REFERENCES gold.dim_tenant(tenant_sk);


--
-- Name: dim_ad dim_ad_platform_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_ad
    ADD CONSTRAINT dim_ad_platform_sk_fkey FOREIGN KEY (platform_sk) REFERENCES gold.dim_platform(platform_sk);


--
-- Name: dim_ad dim_ad_tenant_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_ad
    ADD CONSTRAINT dim_ad_tenant_sk_fkey FOREIGN KEY (tenant_sk) REFERENCES gold.dim_tenant(tenant_sk);


--
-- Name: dim_campaign dim_campaign_ad_account_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_campaign
    ADD CONSTRAINT dim_campaign_ad_account_sk_fkey FOREIGN KEY (ad_account_sk) REFERENCES gold.dim_ad_account(ad_account_sk);


--
-- Name: dim_campaign dim_campaign_platform_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_campaign
    ADD CONSTRAINT dim_campaign_platform_sk_fkey FOREIGN KEY (platform_sk) REFERENCES gold.dim_platform(platform_sk);


--
-- Name: dim_campaign dim_campaign_tenant_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.dim_campaign
    ADD CONSTRAINT dim_campaign_tenant_sk_fkey FOREIGN KEY (tenant_sk) REFERENCES gold.dim_tenant(tenant_sk);


--
-- Name: fact_ad_daily_performance fact_ad_daily_performance_ad_account_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_daily_performance
    ADD CONSTRAINT fact_ad_daily_performance_ad_account_sk_fkey FOREIGN KEY (ad_account_sk) REFERENCES gold.dim_ad_account(ad_account_sk);


--
-- Name: fact_ad_daily_performance fact_ad_daily_performance_ad_group_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_daily_performance
    ADD CONSTRAINT fact_ad_daily_performance_ad_group_sk_fkey FOREIGN KEY (ad_group_sk) REFERENCES gold.dim_ad_group(ad_group_sk);


--
-- Name: fact_ad_daily_performance fact_ad_daily_performance_ad_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_daily_performance
    ADD CONSTRAINT fact_ad_daily_performance_ad_sk_fkey FOREIGN KEY (ad_sk) REFERENCES gold.dim_ad(ad_sk);


--
-- Name: fact_ad_daily_performance fact_ad_daily_performance_campaign_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_daily_performance
    ADD CONSTRAINT fact_ad_daily_performance_campaign_sk_fkey FOREIGN KEY (campaign_sk) REFERENCES gold.dim_campaign(campaign_sk);


--
-- Name: fact_ad_daily_performance fact_ad_daily_performance_date_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_daily_performance
    ADD CONSTRAINT fact_ad_daily_performance_date_sk_fkey FOREIGN KEY (date_sk) REFERENCES gold.dim_date(date_sk);


--
-- Name: fact_ad_daily_performance fact_ad_daily_performance_platform_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_daily_performance
    ADD CONSTRAINT fact_ad_daily_performance_platform_sk_fkey FOREIGN KEY (platform_sk) REFERENCES gold.dim_platform(platform_sk);


--
-- Name: fact_ad_daily_performance fact_ad_daily_performance_tenant_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_daily_performance
    ADD CONSTRAINT fact_ad_daily_performance_tenant_sk_fkey FOREIGN KEY (tenant_sk) REFERENCES gold.dim_tenant(tenant_sk);


--
-- Name: fact_ad_group_daily_device_performance fact_ad_group_daily_device_performance_ad_account_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_group_daily_device_performance
    ADD CONSTRAINT fact_ad_group_daily_device_performance_ad_account_sk_fkey FOREIGN KEY (ad_account_sk) REFERENCES gold.dim_ad_account(ad_account_sk);


--
-- Name: fact_ad_group_daily_device_performance fact_ad_group_daily_device_performance_ad_group_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_group_daily_device_performance
    ADD CONSTRAINT fact_ad_group_daily_device_performance_ad_group_sk_fkey FOREIGN KEY (ad_group_sk) REFERENCES gold.dim_ad_group(ad_group_sk);


--
-- Name: fact_ad_group_daily_device_performance fact_ad_group_daily_device_performance_campaign_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_group_daily_device_performance
    ADD CONSTRAINT fact_ad_group_daily_device_performance_campaign_sk_fkey FOREIGN KEY (campaign_sk) REFERENCES gold.dim_campaign(campaign_sk);


--
-- Name: fact_ad_group_daily_device_performance fact_ad_group_daily_device_performance_date_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_group_daily_device_performance
    ADD CONSTRAINT fact_ad_group_daily_device_performance_date_sk_fkey FOREIGN KEY (date_sk) REFERENCES gold.dim_date(date_sk);


--
-- Name: fact_ad_group_daily_device_performance fact_ad_group_daily_device_performance_platform_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_group_daily_device_performance
    ADD CONSTRAINT fact_ad_group_daily_device_performance_platform_sk_fkey FOREIGN KEY (platform_sk) REFERENCES gold.dim_platform(platform_sk);


--
-- Name: fact_ad_group_daily_device_performance fact_ad_group_daily_device_performance_tenant_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_group_daily_device_performance
    ADD CONSTRAINT fact_ad_group_daily_device_performance_tenant_sk_fkey FOREIGN KEY (tenant_sk) REFERENCES gold.dim_tenant(tenant_sk);


--
-- Name: fact_ad_group_daily_performance_consolidated fact_ad_group_daily_performance_consolidated_ad_account_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_group_daily_performance_consolidated
    ADD CONSTRAINT fact_ad_group_daily_performance_consolidated_ad_account_sk_fkey FOREIGN KEY (ad_account_sk) REFERENCES gold.dim_ad_account(ad_account_sk);


--
-- Name: fact_ad_group_daily_performance_consolidated fact_ad_group_daily_performance_consolidated_ad_group_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_group_daily_performance_consolidated
    ADD CONSTRAINT fact_ad_group_daily_performance_consolidated_ad_group_sk_fkey FOREIGN KEY (ad_group_sk) REFERENCES gold.dim_ad_group(ad_group_sk);


--
-- Name: fact_ad_group_daily_performance_consolidated fact_ad_group_daily_performance_consolidated_campaign_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_group_daily_performance_consolidated
    ADD CONSTRAINT fact_ad_group_daily_performance_consolidated_campaign_sk_fkey FOREIGN KEY (campaign_sk) REFERENCES gold.dim_campaign(campaign_sk);


--
-- Name: fact_ad_group_daily_performance_consolidated fact_ad_group_daily_performance_consolidated_date_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_group_daily_performance_consolidated
    ADD CONSTRAINT fact_ad_group_daily_performance_consolidated_date_sk_fkey FOREIGN KEY (date_sk) REFERENCES gold.dim_date(date_sk);


--
-- Name: fact_ad_group_daily_performance_consolidated fact_ad_group_daily_performance_consolidated_geo_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_group_daily_performance_consolidated
    ADD CONSTRAINT fact_ad_group_daily_performance_consolidated_geo_sk_fkey FOREIGN KEY (geo_sk) REFERENCES gold.dim_geo(geo_sk);


--
-- Name: fact_ad_group_daily_performance_consolidated fact_ad_group_daily_performance_consolidated_platform_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_group_daily_performance_consolidated
    ADD CONSTRAINT fact_ad_group_daily_performance_consolidated_platform_sk_fkey FOREIGN KEY (platform_sk) REFERENCES gold.dim_platform(platform_sk);


--
-- Name: fact_ad_group_daily_performance_consolidated fact_ad_group_daily_performance_consolidated_tenant_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_group_daily_performance_consolidated
    ADD CONSTRAINT fact_ad_group_daily_performance_consolidated_tenant_sk_fkey FOREIGN KEY (tenant_sk) REFERENCES gold.dim_tenant(tenant_sk);


--
-- Name: fact_ad_group_hourly_performance fact_ad_group_hourly_performance_ad_account_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_group_hourly_performance
    ADD CONSTRAINT fact_ad_group_hourly_performance_ad_account_sk_fkey FOREIGN KEY (ad_account_sk) REFERENCES gold.dim_ad_account(ad_account_sk);


--
-- Name: fact_ad_group_hourly_performance fact_ad_group_hourly_performance_ad_group_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_group_hourly_performance
    ADD CONSTRAINT fact_ad_group_hourly_performance_ad_group_sk_fkey FOREIGN KEY (ad_group_sk) REFERENCES gold.dim_ad_group(ad_group_sk);


--
-- Name: fact_ad_group_hourly_performance fact_ad_group_hourly_performance_campaign_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_group_hourly_performance
    ADD CONSTRAINT fact_ad_group_hourly_performance_campaign_sk_fkey FOREIGN KEY (campaign_sk) REFERENCES gold.dim_campaign(campaign_sk);


--
-- Name: fact_ad_group_hourly_performance fact_ad_group_hourly_performance_date_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_group_hourly_performance
    ADD CONSTRAINT fact_ad_group_hourly_performance_date_sk_fkey FOREIGN KEY (date_sk) REFERENCES gold.dim_date(date_sk);


--
-- Name: fact_ad_group_hourly_performance fact_ad_group_hourly_performance_hour_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_group_hourly_performance
    ADD CONSTRAINT fact_ad_group_hourly_performance_hour_sk_fkey FOREIGN KEY (hour_sk) REFERENCES gold.dim_hour(hour_sk);


--
-- Name: fact_ad_group_hourly_performance fact_ad_group_hourly_performance_platform_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_group_hourly_performance
    ADD CONSTRAINT fact_ad_group_hourly_performance_platform_sk_fkey FOREIGN KEY (platform_sk) REFERENCES gold.dim_platform(platform_sk);


--
-- Name: fact_ad_group_hourly_performance fact_ad_group_hourly_performance_tenant_sk_fkey; Type: FK CONSTRAINT; Schema: gold; Owner: pipeline_user
--

ALTER TABLE ONLY gold.fact_ad_group_hourly_performance
    ADD CONSTRAINT fact_ad_group_hourly_performance_tenant_sk_fkey FOREIGN KEY (tenant_sk) REFERENCES gold.dim_tenant(tenant_sk);


--
-- PostgreSQL database dump complete
--


