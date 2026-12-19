DROP MATERIALIZED VIEW IF EXISTS cipsrv_nhdplus_h.nhdpluscatchment_huc12_nphr CASCADE;

DROP SEQUENCE IF EXISTS cipsrv_nhdplus_h.nhdpluscatchment_huc12_nphr_seq;
CREATE SEQUENCE cipsrv_nhdplus_h.nhdpluscatchment_huc12_nphr_seq START WITH 1;

CREATE MATERIALIZED VIEW cipsrv_nhdplus_h.nhdpluscatchment_huc12_nphr(
    objectid
   ,xwalk_huc12
   ,xwalk_huc12_version
   ,areasqkm
   ,globalid
   ,shape
)
AS
SELECT
 NEXTVAL('cipsrv_nhdplus_h.nhdpluscatchment_huc12_nphr_seq')::INTEGER AS objectid
,a.xwalk_huc12
,a.xwalk_huc12_version
,a.areasqkm
,'{' || uuid_generate_v1() || '}' AS globalid
,a.shape
FROM (
   SELECT
    aa.xwalk_huc12
   ,'NPHR'                               AS xwalk_huc12_version
   ,public.ST_AREA(aa.shape)::NUMERIC / 1000000 AS areasqkm
   ,public.ST_TRANSFORM(aa.shape,4269) AS shape
   FROM (
      SELECT
       xxa.xwalk_huc12
      ,cipsrv_engine.remove_holes(
          p_input          := ST_COLLECTIONEXTRACT(ST_UNION(aaa.shape,0.001),3)
         ,p_threshold_sqkm := 0.00009973
       ) AS shape
      FROM
      cipsrv_nhdplus_h.nhdpluscatchment_5070 aaa
      JOIN
      cipsrv_nhdplus_h.nhdpluscatchment_xwalk xxa
      ON
      xxa.nhdplusid = aaa.nhdplusid
      WHERE
      xxa.xwalk_huc12_version = 'NPHR'
      GROUP BY
      xxa.xwalk_huc12
   ) aa
   UNION ALL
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
      cipsrv_nhdplus_h.nhdpluscatchment_3338 bbb
      JOIN
      cipsrv_nhdplus_h.nhdpluscatchment_xwalk xxb
      ON
      xxb.nhdplusid = bbb.nhdplusid
      WHERE
      xxb.xwalk_huc12_version = 'NPHR'
      GROUP BY
      xxb.xwalk_huc12
   ) bb
   UNION ALL
   SELECT
    cc.xwalk_huc12
   ,'NPHR'                               AS xwalk_huc12_version
   ,public.ST_AREA(cc.shape)::NUMERIC / 1000000 AS areasqkm
   ,public.ST_TRANSFORM(cc.shape,4269) AS shape
   FROM (
      SELECT
       xxc.xwalk_huc12
      ,cipsrv_engine.remove_holes(
          p_input          := ST_COLLECTIONEXTRACT(ST_UNION(ccc.shape,0.001),3)
         ,p_threshold_sqkm := 0.00009973
       ) AS shape
      FROM
      cipsrv_nhdplus_h.nhdpluscatchment_26904 ccc
      JOIN
      cipsrv_nhdplus_h.nhdpluscatchment_xwalk xxc
      ON
      xxc.nhdplusid = ccc.nhdplusid
      WHERE
      xxc.xwalk_huc12_version = 'NPHR'
      GROUP BY
      xxc.xwalk_huc12
   ) cc
   UNION ALL
   SELECT
    dd.xwalk_huc12
   ,'NPHR'                               AS xwalk_huc12_version
   ,public.ST_AREA(dd.shape)::NUMERIC / 1000000 AS areasqkm
   ,public.ST_TRANSFORM(dd.shape,4269) AS shape
   FROM (
      SELECT
       xxd.xwalk_huc12
      ,cipsrv_engine.remove_holes(
          p_input          := ST_COLLECTIONEXTRACT(ST_UNION(ddd.shape,0.001),3)
         ,p_threshold_sqkm := 0.00009973
       ) AS shape
      FROM
      cipsrv_nhdplus_h.nhdpluscatchment_32161 ddd
      JOIN
      cipsrv_nhdplus_h.nhdpluscatchment_xwalk xxd
      ON
      xxd.nhdplusid = ddd.nhdplusid
      WHERE
      xxd.xwalk_huc12_version = 'NPHR'
      GROUP BY
      xxd.xwalk_huc12
   ) dd
   UNION ALL
   SELECT
    ee.xwalk_huc12
   ,'NPHR'                               AS xwalk_huc12_version
   ,public.ST_AREA(ee.shape)::NUMERIC / 1000000 AS areasqkm
   ,public.ST_TRANSFORM(ee.shape,4269) AS shape
   FROM (
      SELECT
       xxe.xwalk_huc12
      ,cipsrv_engine.remove_holes(
          p_input          := ST_COLLECTIONEXTRACT(ST_UNION(eee.shape,0.001),3)
         ,p_threshold_sqkm := 0.00009973
       ) AS shape
      FROM
      cipsrv_nhdplus_h.nhdpluscatchment_32655 eee
      JOIN
      cipsrv_nhdplus_h.nhdpluscatchment_xwalk xxe
      ON
      xxe.nhdplusid = eee.nhdplusid
      WHERE
      xxe.xwalk_huc12_version = 'NPHR'
      GROUP BY
      xxe.xwalk_huc12
   ) ee
   UNION ALL
   SELECT
    ff.xwalk_huc12
   ,'NPHR'                               AS xwalk_huc12_version
   ,public.ST_AREA(ff.shape)::NUMERIC / 1000000 AS areasqkm
   ,public.ST_TRANSFORM(ff.shape,4269) AS shape
   FROM (
      SELECT
       xxf.xwalk_huc12
      ,cipsrv_engine.remove_holes(
          p_input          := ST_COLLECTIONEXTRACT(ST_UNION(fff.shape,0.001),3)
         ,p_threshold_sqkm := 0.00009973
       ) AS shape
      FROM
      cipsrv_nhdplus_h.nhdpluscatchment_32702 fff
      JOIN
      cipsrv_nhdplus_h.nhdpluscatchment_xwalk xxf
      ON
      xxf.nhdplusid = fff.nhdplusid
      WHERE
      xxf.xwalk_huc12_version = 'NPHR'
      GROUP BY
      xxf.xwalk_huc12
   ) ff
) a
WHERE
    a.shape IS NOT NULL
AND NOT public.ST_ISEMPTY(a.shape)
AND a.areasqkm > 0.00000005;

ALTER TABLE cipsrv_nhdplus_h.nhdpluscatchment_huc12_nphr OWNER TO cipsrv;
GRANT SELECT ON cipsrv_nhdplus_h.nhdpluscatchment_huc12_nphr TO public;

CREATE UNIQUE INDEX IF NOT EXISTS nhdpluscatchment_huc12_nphr_pk
ON cipsrv_nhdplus_h.nhdpluscatchment_huc12_nphr(xwalk_huc12);

CREATE UNIQUE INDEX IF NOT EXISTS nhdpluscatchment_huc12_nphr_u01
ON cipsrv_nhdplus_h.nhdpluscatchment_huc12_nphr(objectid);

CREATE UNIQUE INDEX IF NOT EXISTS nhdpluscatchment_huc12_nphr_u02
ON cipsrv_nhdplus_h.nhdpluscatchment_huc12_nphr(globalid);

CREATE INDEX IF NOT EXISTS nhdpluscatchment_huc12_nphr_spx
ON cipsrv_nhdplus_h.nhdpluscatchment_huc12_nphr USING gist(shape);

ANALYZE cipsrv_nhdplus_h.nhdpluscatchment_huc12_nphr;

--VACUUM FREEZE ANALYZE cipsrv_nhdplus_h.nhdpluscatchment_huc12_nphr;

