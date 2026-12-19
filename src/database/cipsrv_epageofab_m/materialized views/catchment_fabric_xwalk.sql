DROP MATERIALIZED VIEW IF EXISTS cipsrv_epageofab_m.catchment_fabric_xwalk CASCADE;

DROP SEQUENCE IF EXISTS cipsrv_epageofab_m.catchment_fabric_xwalk_seq;
CREATE SEQUENCE cipsrv_epageofab_m.catchment_fabric_xwalk_seq START WITH 1;

CREATE MATERIALIZED VIEW cipsrv_epageofab_m.catchment_fabric_xwalk(
    objectid
   ,xwalk_huc12
   ,xwalk_method
   ,xwalk_huc12_version
   ,nhdplusid
   ,catchment_areasqkm
   ,overlap_sqkm
   ,vpuid
)
AS
SELECT
 NEXTVAL('cipsrv_epageofab_m.catchment_fabric_xwalk_seq')::INTEGER AS objectid
,a.xwalk_huc12
,a.xwalk_method
,a.xwalk_huc12_version
,a.nhdplusid
,a.catchment_areasqkm
,a.overlap_sqkm
,a.vpuid
FROM (
   /* Load nhdpluscatchment minus Alaska catchments */
   SELECT
    aa.xwalk_huc12
   ,aa.xwalk_method
   ,aa.xwalk_huc12_version
   ,aa.nhdplusid
   ,aa.catchment_areasqkm
   ,aa.overlap_sqkm
   ,aa.vpuid
   FROM
   cipsrv_nhdplus_h.nhdpluscatchment_xwalk aa
   WHERE
   SUBSTR(aa.vpuid,1,2) != '19'
   UNION ALL
   /* Load oceancatchment minus Alaska catchments */
   SELECT
    bb.xwalk_huc12
   ,bb.xwalk_method
   ,bb.xwalk_huc12_version
   ,bb.nhdplusid
   ,bb.catchment_areasqkm
   ,bb.overlap_sqkm
   ,bb.vpuid
   FROM
   cipsrv_nhdplus_h.oceancatchment_xwalk bb
   WHERE
   bb.vpuid != 'H3  3338'
   UNION ALL
   /* Load all Alaska H3 cats */
   SELECT
    cc.xwalk_huc12
   ,cc.xwalk_method
   ,cc.xwalk_huc12_version
   ,cc.nhdplusid
   ,cc.catchment_areasqkm
   ,cc.overlap_sqkm
   ,cc.vpuid
   FROM
   cipsrv_epageofab_m.alaskacatchment_xwalk cc
) a;

ALTER TABLE cipsrv_epageofab_m.catchment_fabric_xwalk OWNER TO cipsrv;
GRANT SELECT ON cipsrv_epageofab_m.catchment_fabric_xwalk TO public;

CREATE UNIQUE INDEX IF NOT EXISTS catchment_fabric_xwalk_pk
ON cipsrv_epageofab_m.catchment_fabric_xwalk(xwalk_huc12_version,nhdplusid);

CREATE UNIQUE INDEX IF NOT EXISTS catchment_fabric_xwalk_u01
ON cipsrv_epageofab_m.catchment_fabric_xwalk(objectid);

CREATE INDEX IF NOT EXISTS catchment_fabric_xwalk_01i
ON cipsrv_epageofab_m.catchment_fabric_xwalk(xwalk_huc12);

CREATE INDEX IF NOT EXISTS catchment_fabric_xwalk_02i
ON cipsrv_epageofab_m.catchment_fabric_xwalk(nhdplusid);

CREATE INDEX IF NOT EXISTS catchment_fabric_xwalk_03i
ON cipsrv_epageofab_m.catchment_fabric_xwalk(xwalk_method);

CREATE INDEX IF NOT EXISTS catchment_fabric_xwalk_04i
ON cipsrv_epageofab_m.catchment_fabric_xwalk(xwalk_huc12_version);

CREATE INDEX IF NOT EXISTS catchment_fabric_xwalk_05i
ON cipsrv_epageofab_m.catchment_fabric_xwalk(vpuid);

CREATE INDEX IF NOT EXISTS catchment_fabric_xwalk_01f
ON cipsrv_epageofab_m.catchment_fabric_xwalk(SUBSTR(vpuid,1,2));

ANALYZE cipsrv_epageofab_m.catchment_fabric_xwalk;

--VACUUM FREEZE ANALYZE cipsrv_epageofab_m.catchment_fabric_xwalk;

