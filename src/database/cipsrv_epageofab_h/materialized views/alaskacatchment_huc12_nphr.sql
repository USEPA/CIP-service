DROP MATERIALIZED VIEW IF EXISTS cipsrv_epageofab_h.alaskacatchment_huc12_nphr CASCADE;

DROP SEQUENCE IF EXISTS cipsrv_epageofab_h.alaskacatchment_huc12_nphr_seq;
CREATE SEQUENCE cipsrv_epageofab_h.alaskacatchment_huc12_nphr_seq START WITH 1;

CREATE MATERIALIZED VIEW cipsrv_epageofab_h.alaskacatchment_huc12_nphr(
    objectid
   ,xwalk_huc12
   ,xwalk_huc12_version
   ,areasqkm
   ,globalid
   ,shape
)
AS
SELECT
 NEXTVAL('cipsrv_epageofab_h.alaskacatchment_huc12_nphr_seq')::INTEGER AS objectid
,a.xwalk_huc12
,a.xwalk_huc12_version
,a.areasqkm
,'{' || uuid_generate_v1() || '}' AS globalid
,a.shape
FROM (
   SELECT
    bb.xwalk_huc12
   ,'NPHR'                               AS xwalk_huc12_version
   ,public.ST_AREA(bb.shape)::NUMERIC / 1000000 AS areasqkm
   ,public.ST_TRANSFORM(bb.shape,4269) AS shape
   FROM (
      SELECT
       xxb.xwalk_huc12
      ,cipsrv_engine.remove_holes(
          p_input          := ST_COLLECTIONEXTRACT(ST_UNION(bbb.shape,0.001),3)
         ,p_threshold_sqkm := 0.00009973
       ) AS shape
      FROM
      cipsrv_epageofab_h.alaskacatchment_3338 bbb
      JOIN
      cipsrv_epageofab_h.alaskacatchment_xwalk xxb
      ON
      xxb.nhdplusid = bbb.nhdplusid
      WHERE
      xxb.xwalk_huc12_version = 'NPHR'
      GROUP BY
      xxb.xwalk_huc12
   ) bb
) a
WHERE
    a.shape IS NOT NULL
AND NOT public.ST_ISEMPTY(a.shape)
AND a.areasqkm > 0.00000005;

ALTER TABLE cipsrv_epageofab_h.alaskacatchment_huc12_nphr OWNER TO cipsrv;
GRANT SELECT ON cipsrv_epageofab_h.alaskacatchment_huc12_nphr TO public;

CREATE UNIQUE INDEX IF NOT EXISTS alaskacatchment_huc12_nphr_pk
ON cipsrv_epageofab_h.alaskacatchment_huc12_nphr(xwalk_huc12);

CREATE UNIQUE INDEX IF NOT EXISTS alaskacatchment_huc12_nphr_u01
ON cipsrv_epageofab_h.alaskacatchment_huc12_nphr(objectid);

CREATE UNIQUE INDEX IF NOT EXISTS alaskacatchment_huc12_nphr_u02
ON cipsrv_epageofab_h.alaskacatchment_huc12_nphr(globalid);

CREATE INDEX IF NOT EXISTS alaskacatchment_huc12_nphr_spx
ON cipsrv_epageofab_h.alaskacatchment_huc12_nphr USING gist(shape);

ANALYZE cipsrv_epageofab_h.alaskacatchment_huc12_nphr;

--VACUUM FREEZE ANALYZE cipsrv_epageofab_h.alaskacatchment_huc12_nphr;

