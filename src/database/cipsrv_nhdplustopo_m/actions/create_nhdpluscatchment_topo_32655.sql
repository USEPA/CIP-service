DROP TABLE IF EXISTS cipsrv_nhdplustopo_m.nhdpluscatchment_32655_topo CASCADE;

DO $$
BEGIN
   IF EXISTS (SELECT 1 FROM topology.topology WHERE name = 'cipsrv_nhdplustopo_m_nhdpluscatchment_32655') 
   THEN
      PERFORM topology.DropTopology('cipsrv_nhdplustopo_m_nhdpluscatchment_32655');
   END IF;
END;$$;

DROP SCHEMA IF EXISTS cipsrv_nhdplustopo_m_nhdpluscatchment_32655 CASCADE;

CREATE TABLE IF NOT EXISTS cipsrv_nhdplustopo_m.nhdpluscatchment_32655_topo(
    objectid           INTEGER    NOT NULL
   ,nhdplusid          BIGINT     NOT NULL
   ,sourcefc           VARCHAR
   ,gridcode           INTEGER
   ,areasqkm           NUMERIC    NOT NULL
   ,vpuid              VARCHAR    NOT NULL
   ,CONSTRAINT nhdpluscatchment_32655_topo_pk  PRIMARY KEY(nhdplusid)
   ,CONSTRAINT nhdpluscatchment_32655_topo_u01 UNIQUE(objectid)
);

ALTER TABLE IF EXISTS cipsrv_nhdplustopo_m.nhdpluscatchment_32655_topo
OWNER to cipsrv;

GRANT SELECT ON TABLE cipsrv_nhdplustopo_m.nhdpluscatchment_32655_topo TO PUBLIC;

CREATE INDEX IF NOT EXISTS nhdpluscatchment_32655_topo_i01
ON cipsrv_nhdplustopo_m.nhdpluscatchment_32655_topo(sourcefc);

CREATE INDEX IF NOT EXISTS nhdpluscatchment_32655_topo_i02
ON cipsrv_nhdplustopo_m.nhdpluscatchment_32655_topo(vpuid);

SELECT topology.CreateTopology(
    atopology    := 'cipsrv_nhdplustopo_m_nhdpluscatchment_32655'
   ,srid         := 32655
   ,prec         := 0.001
   ,useslargeids := TRUE
);

SELECT topology.AddTopoGeometryColumn(
    toponame := 'cipsrv_nhdplustopo_m_nhdpluscatchment_32655'
   ,schema   := 'cipsrv_nhdplustopo_m'
   ,tbl      := 'nhdpluscatchment_32655_topo'
   ,col      := 'topo_geom'
   ,ltype    := 'POLYGON'
);

GRANT USAGE ON SCHEMA cipsrv_nhdplustopo_m_nhdpluscatchment_32655           TO PUBLIC;
GRANT SELECT ON TABLE cipsrv_nhdplustopo_m_nhdpluscatchment_32655.edge_data TO PUBLIC;
GRANT SELECT ON TABLE cipsrv_nhdplustopo_m_nhdpluscatchment_32655.face      TO PUBLIC;
GRANT SELECT ON TABLE cipsrv_nhdplustopo_m_nhdpluscatchment_32655.relation  TO PUBLIC;
GRANT SELECT ON TABLE cipsrv_nhdplustopo_m_nhdpluscatchment_32655.node      TO PUBLIC;

CREATE OR REPLACE PROCEDURE cipsrv_nhdplustopo_m.nuketopo_32655(
    IN p_blast_zone GEOMETRY
)
LANGUAGE 'plpgsql'
AS $BODY$
DECLARE
   sdo_input     GEOMETRY;
   ary_topoids   BIGINT[];
   int_count     INTEGER;
   sdo_bbox      GEOMETRY;
   
BEGIN

   IF ST_SRID(p_blast_zone) = 32655
   THEN
      sdo_input := p_blast_zone;
   
   ELSE
      sdo_input := ST_TRANSFORM(p_blast_zone,32655);

   END IF;
   
   SELECT
   ARRAY(
      SELECT
      (b.topo_geom).id
      FROM
      cipsrv_nhdplus_m.nhdpluscatchment_32655 a
      JOIN
      cipsrv_nhdplustopo_m.nhdpluscatchment_32655_topo b
      ON
      b.objectid = a.objectid
      WHERE
      ST_INTERSECTS(
          a.shape
         ,sdo_input
      )
   )
   INTO ary_topoids;

   RAISE WARNING 'found % catchments',ARRAY_LENGTH(ary_topoids,1);
   
   IF COALESCE(ARRAY_LENGTH(ary_topoids,1),0) = 0
   THEN
      RETURN;
   
   END IF;
   
   DELETE FROM cipsrv_nhdplustopo_m.nhdpluscatchment_32655_topo a
   WHERE
   (a.topo_geom).id = ANY(ary_topoids);
   
   GET DIAGNOSTICS int_count = ROW_COUNT;
   
   RAISE WARNING 'deleted % topo features',int_count;
   
   DELETE FROM cipsrv_nhdplustopo_m_nhdpluscatchment_32655.relation a
   WHERE
   a.topogeo_id = ANY(ary_topoids);
   
   GET DIAGNOSTICS int_count = ROW_COUNT;
   
   RAISE WARNING 'deleted % relation elements',int_count;
   
   COMMIT;
   
   sdo_bbox := ST_BUFFER(sdo_input,1000);
   
   PERFORM RemoveUnusedPrimitives('cipsrv_nhdplustopo_m_nhdpluscatchment_32655',sdo_bbox);
   
   COMMIT;
   
END
$BODY$;

CREATE OR REPLACE PROCEDURE cipsrv_nhdplustopo_m.unravel_topology_32655(
    IN  p_bad_edge_id      INTEGER
   ,OUT out_avoid_objectid INTEGER[]
)
LANGUAGE 'plpgsql'
AS $BODY$
DECLARE
   int_left_face      INTEGER;
   int_right_face     INTEGER;
   int_topogeo_id     INTEGER;
   int_objectid       INTEGER;
   
   ary_topogeo_id     INTEGER[];
   out_avoid_objectid INTEGER[];
   
BEGIN

   SELECT
    a.left_face
   ,a.right_face
   INTO
    int_left_face
   ,int_right_face
   FROM
   cipsrv_nhdplustopo_m_nhdpluscatchment_32655.edge_data a
   WHERE
   a.edge_id = p_bad_edge_id;
   
   IF int_left_face IS NULL
   THEN
      RAISE WARNING 'edge not found';
      RETURN;
      
   END IF;
   
   IF int_left_face > 0
   THEN
      SELECT
      a.topogeo_id
      INTO 
      int_topogeo_id
      FROM
      cipsrv_nhdplustopo_m_nhdpluscatchment_32655.relation a
      WHERE
      a.element_id = int_left_face;
      
      SELECT
      a.objectid
      INTO 
      int_objectid
      FROM
      cipsrv_nhdplustopo_m.nhdpluscatchment_32655_topo a
      WHERE
      (a.topo_geom).id = int_topogeo_id;

      IF int_topogeo_id IS NOT NULL
      THEN
         ary_topogeo_id := array_append(ary_topogeo_id,int_topogeo_id);
      
      END IF;
      
      IF int_objectid IS NOT NULL
      THEN
         out_avoid_objectid   := array_append(out_avoid_objectid,int_objectid);    
         
      END IF;
      
   END IF;
   
   IF int_right_face > 0
   THEN
      SELECT
      a.topogeo_id
      INTO 
      int_topogeo_id
      FROM
      cipsrv_nhdplustopo_m_nhdpluscatchment_32655.relation a
      WHERE
      a.element_id = int_right_face;
      
      SELECT
      a.objectid
      INTO 
      int_objectid
      FROM
      cipsrv_nhdplustopo_m.nhdpluscatchment_32655_topo a
      WHERE
      (a.topo_geom).id = int_topogeo_id;

      IF int_topogeo_id IS NOT NULL
      THEN
         ary_topogeo_id := array_append(ary_topogeo_id,int_topogeo_id);
      
      END IF;
      
      IF int_objectid IS NOT NULL
      THEN
         out_avoid_objectid   := array_append(out_avoid_objectid,int_objectid);    
         
      END IF;
      
   END IF;

   FOR i IN 1 .. array_length(ary_topogeo_id,1)
   LOOP
      
      RAISE WARNING ' deleting objectid %',int_objectid;
      DELETE FROM cipsrv_nhdplustopo_m.nhdpluscatchment_32655_topo a
      WHERE a.objectid = out_avoid_objectid[i];
    
      RAISE WARNING ' deleting relation %',int_topogeo_id;
      DELETE FROM cipsrv_nhdplustopo_m_nhdpluscatchment_32655.relation a
      WHERE a.topogeo_id = ary_topogeo_id[i];
      
   END LOOP;

   RAISE WARNING ' deleting edge %',p_bad_edge_id;
   PERFORM ST_RemEdgeNewFace('cipsrv_nhdplustopo_m_nhdpluscatchment_32655',p_bad_edge_id);
   COMMIT;
   
END 
$BODY$;

CREATE OR REPLACE PROCEDURE cipsrv_nhdplustopo_m.load_32655(
    IN p_vpuid   VARCHAR
   ,IN p_chunk   INTEGER  DEFAULT 10000
   ,IN p_commit  INTEGER  DEFAULT 1000
   ,IN p_analyze INTEGER  DEFAULT 5000
   ,IN p_focus   GEOMETRY DEFAULT NULL
)
LANGUAGE 'plpgsql'
AS $BODY$
DECLARE
   rec              RECORD;
   rec2             RECORD;
   int_cmt          INTEGER;
   int_anl          INTEGER;
   bad_edge         INTEGER;
   int_chunk        INTEGER;
   tmp_objs         INTEGER[];
   avoid_objs       INTEGER[];  
   boo_check        BOOLEAN;
   int_cnt          INTEGER;
   
BEGIN

   int_chunk := p_chunk;
   int_cmt := 0;
   int_anl := 0;
   
   <<outer>>
   FOR i IN 1 .. 100000
   LOOP
      boo_check := FALSE;
      
      <<inner>>
      FOR rec IN 
      SELECT
      DISTINCT a.objectid
      FROM
      cipsrv_nhdplus_m.nhdpluscatchment_32655 a
      JOIN
      cipsrv_nhdplustopo_m_nhdpluscatchment_32655.edge_data b
      ON ST_INTERSECTS(a.shape,b.geom)
      WHERE
          (p_vpuid = 'ALL' OR a.vpuid = p_vpuid)
      AND NOT EXISTS (SELECT 1 FROM cipsrv_nhdplustopo_m.nhdpluscatchment_32655_topo c WHERE c.objectid = a.objectid)
      AND ( b.left_face != 0 OR b.right_face != 0  ) 
      AND a.objectid != ALL(COALESCE(avoid_objs,ARRAY[]::INT[]))
      AND (
         p_focus IS NULL
         OR
         ST_INTERSECTS(
             a.shape
            ,ST_TRANSFORM(p_focus,32655)
         )
      )
      LIMIT int_chunk
      LOOP
         boo_check := TRUE;
         
         BEGIN
            INSERT INTO cipsrv_nhdplustopo_m.nhdpluscatchment_32655_topo(
               objectid, nhdplusid, sourcefc, gridcode, areasqkm, vpuid, topo_geom)
            SELECT
             aa.objectid
            ,aa.nhdplusid
            ,aa.sourcefc
            ,aa.gridcode
            ,aa.areasqkm
            ,aa.vpuid
            ,topology.toTopoGeom(
                aa.shape
               ,'cipsrv_nhdplustopo_m_nhdpluscatchment_32655'
               ,1
               ,0.001
             )
            FROM
            cipsrv_nhdplus_m.nhdpluscatchment_32655 aa
            WHERE 
            aa.objectid = rec.objectid;
            
            int_cmt := int_cmt + 1;
            int_anl := int_anl + 1;
            
         EXCEPTION
            WHEN OTHERS 
            THEN
               ROLLBACK;
               
               IF SQLERRM = 'index returned tuples in wrong order'
               THEN
                  RAISE WARNING '   bouncing on tuple ordering for %',rec.objectid;
                  
                  BEGIN
                     INSERT INTO cipsrv_nhdplustopo_m.nhdpluscatchment_32655_topo(
                        objectid, nhdplusid, sourcefc, gridcode, areasqkm, vpuid, topo_geom)
                     SELECT
                      aa.objectid
                     ,aa.nhdplusid
                     ,aa.sourcefc
                     ,aa.gridcode
                     ,aa.areasqkm
                     ,aa.vpuid
                     ,topology.toTopoGeom(
                         ST_UNION(aa.shape,aa.shape)
                        ,'cipsrv_nhdplustopo_m_nhdpluscatchment_32655'
                        ,1
                        ,0.001
                      )
                     FROM
                     cipsrv_nhdplus_m.nhdpluscatchment_32655 aa
                     WHERE
                     aa.objectid = rec.objectid;
                     
                     int_cmt := int_cmt + 1;
                     int_anl := int_anl + 1;
                  
                  EXCEPTION
                     WHEN OTHERS 
                     THEN
                        ROLLBACK;
                        
                        RAISE WARNING '   unable to bounce, will skip %',rec.objectid;
                        avoid_objs := ARRAY_APPEND(avoid_objs,rec.objectid);
                        
                        int_cmt := int_cmt + 1;
                        int_anl := int_anl + 1;
                     
                  END;
                  
               ELSIF SQLERRM = 'Second line start point too far from first line end point'
               THEN
                  RAISE WARNING '   point distance issue with objectid %, will avoid', rec.objectid;
                  avoid_objs := ARRAY_APPEND(avoid_objs,rec.objectid);
                  
                  int_cmt := int_cmt + 1;
                  int_anl := int_anl + 1;
                  
               ELSIF SQLERRM = 'SQL/MM Spatial exception - geometry crosses a node'
               THEN
                  RAISE WARNING '   geometry crosses a node issue with objectid %, will avoid', rec.objectid;
                  avoid_objs := ARRAY_APPEND(avoid_objs,rec.objectid);
                  
                  int_cmt := int_cmt + 1;
                  int_anl := int_anl + 1;
                  
               ELSE
                  RAISE WARNING '%',SQLERRM;
                  bad_edge := (SPLIT_PART(SQLERRM,' ',-1))::INTEGER;
                  RAISE WARNING 'bad edge: % for objectid %',bad_edge,rec.objectid;
                  CALL cipsrv_nhdplustopo_m.unravel_topology_32655(bad_edge,tmp_objs);
                  avoid_objs := ARRAY_CAT(avoid_objs,tmp_objs);
                  avoid_objs := ARRAY_APPEND(avoid_objs,rec.objectid);
               
               END IF;
               
         END;
         
         IF int_anl >= p_analyze
         THEN
            COMMIT;
            RAISE WARNING '   committing and analyzing %', int_anl;
            EXECUTE 'ANALYZE cipsrv_nhdplustopo_m_nhdpluscatchment_32655.edge_data';
            EXECUTE 'ANALYZE cipsrv_nhdplustopo_m_nhdpluscatchment_32655.face';
            int_cmt := 0;
            int_anl := 0;
            
         ELSE         
            IF int_cmt >= p_commit
            THEN
               COMMIT;
               RAISE WARNING '   commiting %',int_cmt;
               int_cmt := 0;
               
            END IF;
            
         END IF;        
         
      END LOOP;
       
      IF NOT boo_check
      THEN
         INSERT INTO cipsrv_nhdplustopo_m.nhdpluscatchment_32655_topo(
            objectid, nhdplusid, sourcefc, gridcode, areasqkm, vpuid, topo_geom)
         SELECT
          aa.objectid
         ,aa.nhdplusid
         ,aa.sourcefc
         ,aa.gridcode
         ,aa.areasqkm
         ,aa.vpuid
         ,topology.toTopoGeom(
             aa.shape
            ,'cipsrv_nhdplustopo_m_nhdpluscatchment_32655'
            ,1
            ,0.001
          )
         FROM
         cipsrv_nhdplus_m.nhdpluscatchment_32655 aa
         WHERE
             (p_vpuid = 'ALL' OR aa.vpuid = p_vpuid)
         AND NOT EXISTS (SELECT 1 FROM cipsrv_nhdplustopo_m.nhdpluscatchment_32655_topo cc WHERE cc.objectid = aa.objectid)
         AND aa.objectid != ALL(COALESCE(avoid_objs,ARRAY[]::INT[]))
         AND (
            p_focus IS NULL
            OR
            ST_INTERSECTS(
                aa.shape
               ,ST_TRANSFORM(p_focus,32655)
            )
         )
         LIMIT 1;
         
         GET DIAGNOSTICS int_cnt = ROW_COUNT;
         RAISE WARNING '   adding % new seed',int_cnt;
         
         IF int_cnt = 0
         THEN
            RAISE WARNING '   % seems done',p_vpuid;
            EXIT outer;
            
         END IF;
         
      END IF;
      
      COMMIT;

   END LOOP;

   COMMIT;   
   
END 
$BODY$;

DO $$DECLARE   
BEGIN
   CALL cipsrv_nhdplustopo_m.load_32655('ALL',p_commit := 100);
   
END$$;

