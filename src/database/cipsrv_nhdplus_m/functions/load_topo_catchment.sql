DO $$DECLARE 
   a VARCHAR;b VARCHAR;
BEGIN
   SELECT p.oid::regproc,pg_get_function_identity_arguments(p.oid)
   INTO a,b FROM pg_catalog.pg_proc p LEFT JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
   WHERE p.oid::regproc::text = 'cipsrv_nhdplus_m.load_topo_catchment';
   IF b IS NOT NULL THEN 
   EXECUTE FORMAT('DROP FUNCTION IF EXISTS %s(%s)',a,b);ELSE
   IF a IS NOT NULL THEN EXECUTE FORMAT('DROP FUNCTION IF EXISTS %s',a);END IF;END IF;
END$$;

CREATE OR REPLACE FUNCTION cipsrv_nhdplus_m.load_topo_catchment(
    IN  p_grid_srid               INTEGER
   ,IN  p_catchment_count         INTEGER DEFAULT NULL
   ,IN  p_reference_id            BIGINT  DEFAULT NULL
   ,IN  p_debug                   BOOLEAN DEFAULT FALSE
   ,OUT out_total_areasqkm        NUMERIC
   ,OUT out_geometry              public.GEOMETRY
   ,OUT out_return_code           INTEGER
   ,OUT out_status_message        VARCHAR
)
VOLATILE
AS $BODY$ 
DECLARE
   rec               RECORD;
   ary_edges         BIGINT[];
   ary_rings         BIGINT[];
   int_edge_count    INTEGER;
   sdo_ring          public.GEOMETRY;
   int_sanity        INTEGER;
   ary_polygons      public.GEOMETRY[];
   ary_holes         public.GEOMETRY[];
   boo_running       BOOLEAN;
   str_sql           TEXT;
   int_count         INTEGER;
   
BEGIN

   ----------------------------------------------------------------------------
   -- Step 10
   -- Create temporary edge table
   ----------------------------------------------------------------------------
   IF cipsrv_engine.temp_table_exists('tmp_delineation_edges')
   THEN
      TRUNCATE TABLE tmp_delineation_edges;
      
   ELSE
      CREATE TEMPORARY TABLE tmp_delineation_edges(
          edge_id        BIGINT 
         ,interior_side  VARCHAR(1)
         ,start_node_id  BIGINT
         ,end_node_id    BIGINT
         ,shape          public.GEOMETRY 
         ,touch_count    INTEGER
      );

      CREATE UNIQUE INDEX tmp_delineation_edges_pk
      ON tmp_delineation_edges(edge_id);
      
      CREATE INDEX tmp_delineation_edges_01i
      ON tmp_delineation_edges(start_node_id);
            
      CREATE INDEX tmp_delineation_edges_02i
      ON tmp_delineation_edges(end_node_id);

   END IF;
   
   ----------------------------------------------------------------------------
   -- Step 20
   -- Create temporary ring table
   ----------------------------------------------------------------------------
   IF cipsrv_engine.temp_table_exists('tmp_delineation_rings')
   THEN
      TRUNCATE TABLE tmp_delineation_rings;
      
   ELSE
      CREATE TEMPORARY TABLE tmp_delineation_rings(
          ring_id        BIGINT
         ,ring_type      VARCHAR(1)
         ,shape          public.GEOMETRY
      );

      CREATE UNIQUE INDEX tmp_delineation_rings_pk
      ON tmp_delineation_rings(ring_id);

   END IF;
   
   ----------------------------------------------------------------------------
   -- Step 30
   -- Create temporary ring table
   ----------------------------------------------------------------------------
   IF cipsrv_engine.temp_table_exists('tmp_delineation_faces')
   THEN
      TRUNCATE TABLE tmp_delineation_faces;
      
   ELSE
      CREATE TEMPORARY TABLE tmp_delineation_faces(
          face_id        BIGINT
      );

      CREATE UNIQUE INDEX tmp_delineation_faces_pk
      ON tmp_delineation_faces(face_id);

   END IF;

   ----------------------------------------------------------------------------
   -- Step 40
   -- Load the edges into temporary table
   ----------------------------------------------------------------------------  
   str_sql := '
      INSERT INTO tmp_delineation_faces(
         face_id
      )
      SELECT 
      a.element_id 
      FROM 
      cipsrv_nhdplustopo_m_nhdpluscatchment_' || p_grid_srid::VARCHAR || '.relation a 
      JOIN (   
         SELECT 
         aa.topo_geom 
         FROM 
         cipsrv_nhdplustopo_m.nhdpluscatchment_' || p_grid_srid::VARCHAR || '_topo aa 
         JOIN
         tmp_catchments bb
         ON
         aa.nhdplusid = bb.nhdplusid
      ) b 
      ON 
      a.layer_id = (b.topo_geom).layer_id AND 
      a.topogeo_id = (b.topo_geom).id 
      WHERE 
      a.element_type = 3
   ';
   EXECUTE str_sql;
   
   IF p_debug
   THEN
      GET DIAGNOSTICS int_count = ROW_COUNT;
      RAISE WARNING 'faces: %',int_count;
   
   END IF;
   
   str_sql := '
      INSERT INTO tmp_delineation_edges(
          edge_id
         ,interior_side
         ,start_node_id
         ,end_node_id
         ,shape
         ,touch_count
      )
      SELECT
       a1.edge_id
      ,''L''
      ,a1.start_node
      ,a1.end_node
      ,a1.geom
      ,0
      FROM
      cipsrv_nhdplustopo_m_nhdpluscatchment_' || p_grid_srid::VARCHAR || '.edge_data a1 
      WHERE 
      EXISTS (SELECT 1 FROM tmp_delineation_faces f1 where f1.face_id = a1.left_face) AND 
      NOT EXISTS (SELECT 1 FROM tmp_delineation_faces f2 WHERE f2.face_id = a1.right_face) 
      UNION ALL SELECT 
       a2.edge_id
      ,''R''
      ,a2.start_node
      ,a2.end_node
      ,a2.geom
      ,0
      FROM 
      cipsrv_nhdplustopo_m_nhdpluscatchment_' || p_grid_srid::VARCHAR || '.edge_data a2 
      WHERE 
      NOT EXISTS (SELECT 1 FROM tmp_delineation_faces f3 where f3.face_id = a2.left_face) AND 
      EXISTS (SELECT 1 FROM tmp_delineation_faces f4 WHERE f4.face_id = a2.right_face)
   ';
   EXECUTE str_sql;
   
   IF p_debug
   THEN
      GET DIAGNOSTICS int_count = ROW_COUNT;
      RAISE WARNING 'edges: %',int_count;
   
   END IF;

   ----------------------------------------------------------------------------
   -- Step 50
   -- Pull out any single edge rings
   ----------------------------------------------------------------------------
   WITH insertedges AS (
      INSERT INTO tmp_delineation_rings(
          ring_id
         ,ring_type
         ,shape
      )
      SELECT
       a.edge_id
      ,CASE
       WHEN   (public.ST_ISPOLYGONCCW(public.ST_MAKEPOLYGON(a.shape)) AND a.interior_side = 'L') 
       OR (NOT public.ST_ISPOLYGONCCW(public.ST_MAKEPOLYGON(a.shape)) AND a.interior_side = 'R')
       THEN
         'E'
       ELSE
         'I'
       END AS ring_type
      ,a.shape
      FROM
      tmp_delineation_edges a
      WHERE
      a.start_node_id = a.end_node_id
      RETURNING ring_id
   )
   SELECT
   ARRAY_AGG(ring_id)
   INTO ary_edges
   FROM
   insertedges;

   IF p_debug
   THEN
      GET DIAGNOSTICS int_count = ROW_COUNT;
      RAISE WARNING 'single edge rings: % %',int_count,ary_edges[1];
   
   END IF;
   
   DELETE FROM tmp_delineation_edges
   WHERE edge_id = ANY(ary_edges);

   ----------------------------------------------------------------------------
   -- Step 60
   -- Recursively pull out rings
   ----------------------------------------------------------------------------
   SELECT 
   COUNT(*)
   INTO int_edge_count
   FROM
   tmp_delineation_edges a; 

   IF p_debug
   THEN
      RAISE WARNING 'starting edge count: %',int_edge_count;

   END IF;
   
   int_sanity := 1;
   boo_running := TRUE;
   WHILE boo_running
   LOOP
      boo_running := cipsrv_engine.edges2rings(
          p_topology := 'cipsrv_nhdplustopo_m_nhdpluscatchment_' || p_grid_srid::VARCHAR   
         ,p_debug    := p_debug
      ); 

      IF p_debug
      THEN
         RAISE WARNING 'ring count: %',(SELECT COUNT(*) FROM tmp_delineation_rings);
         RAISE WARNING 'edge count: %',(SELECT COUNT(*) FROM tmp_delineation_edges);
      
      END IF;
      
      int_sanity := int_sanity + 1;
      
      IF int_sanity > 8000
      THEN
         RAISE EXCEPTION 'sanity check: %',p_reference_id;
         
      END IF;
      
   END LOOP;
   
   ----------------------------------------------------------------------------
   -- Step 70
   -- Organize the polygons outer and inner rings
   ----------------------------------------------------------------------------
   FOR rec IN 
      SELECT
       a.ring_id 
      ,a.shape
      FROM
      tmp_delineation_rings a
      WHERE
      a.ring_type = 'E'
      ORDER BY
      public.ST_AREA(public.ST_MAKEPOLYGON(a.shape)) ASC
   LOOP
      ary_holes := NULL;
      
      SELECT
       ARRAY_AGG(b.ring_id)
      ,ARRAY_AGG(b.shape)
      INTO 
       ary_rings
      ,ary_holes
      FROM
      tmp_delineation_rings b
      WHERE
          b.ring_type = 'I'
      AND public.ST_INTERSECTS(
          public.ST_MAKEPOLYGON(rec.shape)
         ,b.shape
      );
   
      IF ary_rings IS NULL
      OR array_length(ary_rings,1) = 0
      THEN
         sdo_ring := public.ST_MAKEPOLYGON(rec.shape);
         
      ELSE
         sdo_ring := public.ST_MAKEPOLYGON(rec.shape,ary_holes);
         
         DELETE FROM tmp_delineation_rings
         WHERE ring_id = ANY(ary_rings);
         
      END IF;
   
      ary_polygons := ARRAY_APPEND(ary_polygons,sdo_ring);
   
   END LOOP;
      
   ----------------------------------------------------------------------------
   -- Step 80
   -- Generate the final results
   ----------------------------------------------------------------------------
   IF ARRAY_LENGTH(ary_polygons,1) = 1
   THEN
      out_geometry := public.ST_FORCEPOLYGONCCW(ary_polygons[1]);
      
   ELSE
      out_geometry := public.ST_FORCEPOLYGONCCW(public.ST_COLLECT(ary_polygons));
      
   END IF;

   ----------------------------------------------------------------------------
   -- Step 90
   -- Calculate the area
   ----------------------------------------------------------------------------
   out_total_areasqkm := public.ST_AREA(public.ST_TRANSFORM(out_geometry,4326)::GEOGRAPHY) * 0.0000010;

   ----------------------------------------------------------------------------
   -- Step 100
   -- Insert results as nad83
   ----------------------------------------------------------------------------
   INSERT INTO tmp_catchments(
       nhdplusid
      ,sourcefc
      ,areasqkm
      ,shape
   ) VALUES (
       -9999999
      ,'AGGR'
      ,out_total_areasqkm
      ,public.ST_TRANSFORM(out_geometry,4269)
   );
   
   out_return_code := 0;
   
   RETURN; 
   
END;
$BODY$
LANGUAGE plpgsql;

DO $$DECLARE 
   a VARCHAR;b VARCHAR;
BEGIN
   SELECT p.oid::regproc,pg_get_function_identity_arguments(p.oid)
   INTO a,b FROM pg_catalog.pg_proc p LEFT JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
   WHERE p.oid::regproc::text = 'cipsrv_nhdplus_m.load_topo_catchment';
   IF b IS NOT NULL THEN 
   EXECUTE FORMAT('ALTER FUNCTION %s(%s) OWNER TO cipsrv',a,b);
   EXECUTE FORMAT('GRANT EXECUTE ON FUNCTION %s(%s) TO PUBLIC',a,b);
   ELSE
   IF a IS NOT NULL THEN 
   EXECUTE FORMAT('ALTER FUNCTION %s OWNER TO cipsrv',a);
   EXECUTE FORMAT('GRANT EXECUTE ON FUNCTION %s TO PUBLIC',a);
   ELSE RAISE EXCEPTION 'prob'; 
   END IF;END IF;
END$$;

