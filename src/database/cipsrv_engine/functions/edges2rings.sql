DO $$DECLARE 
   a VARCHAR;b VARCHAR;
BEGIN
   SELECT p.oid::regproc,pg_get_function_identity_arguments(p.oid)
   INTO a,b FROM pg_catalog.pg_proc p LEFT JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
   WHERE p.oid::regproc::text = 'cipsrv_engine.edges2rings';
   IF b IS NOT NULL THEN 
   EXECUTE FORMAT('DROP FUNCTION IF EXISTS %s(%s)',a,b);ELSE
   IF a IS NOT NULL THEN EXECUTE FORMAT('DROP FUNCTION IF EXISTS %s',a);END IF;END IF;
END$$;

CREATE OR REPLACE FUNCTION cipsrv_engine.edges2rings(
    IN  p_topology VARCHAR
   ,IN  p_debug    BOOLEAN DEFAULT FALSE
)
RETURNS BOOLEAN
VOLATILE
AS $BODY$ 
DECLARE
   int_edge_id        BIGINT;
   ary_edge_id        BIGINT[];
   ary_interior_side  VARCHAR(1)[];
   ary_start_node_id  BIGINT[];
   ary_end_node_id    BIGINT[];
   ary_node_edges     BIGINT[];
   ary_shape          public.GEOMETRY[];
   int_touch_count    INTEGER;
   
   str_snake_interior VARCHAR(1);
   int_snake_start_id BIGINT;
   int_snake_end_id   BIGINT;
   sdo_snake_shape    public.GEOMETRY;
   ary_snake_body     BIGINT[];
   
   boo_forwards       BOOLEAN;
   boo_backwards      BOOLEAN;
   boo_ccw            BOOLEAN;
   str_ring_type      VARCHAR(1);
   int_sanity         INTEGER;
   
   int_best_choice    BIGINT;
   
BEGIN

   -----------------------------------------------------------------------------
   -- Step 10
   -- Pick out a random edge
   -----------------------------------------------------------------------------
   SELECT
    a.edge_id
   ,a.interior_side
   ,a.start_node_id
   ,a.end_node_id
   ,a.shape
   ,a.touch_count
   INTO
    int_edge_id
   ,str_snake_interior
   ,int_snake_start_id
   ,int_snake_end_id
   ,sdo_snake_shape
   ,int_touch_count
   FROM
   tmp_delineation_edges a
   ORDER BY
   RANDOM()
   LIMIT 1;
      
   IF int_edge_id IS NULL
   THEN  
      IF p_debug
      THEN
         RAISE WARNING ' no additional edges found ';
         
      END IF;      
      
      RETURN FALSE;
      
   END IF;
   
   IF p_debug
   THEN
      RAISE WARNING ' seed edge % start node % end node % interior %',int_edge_id,int_snake_start_id,int_snake_end_id,str_snake_interior;
      
   END IF;

   ary_snake_body := ARRAY[int_edge_id];
   
   -----------------------------------------------------------------------------
   -- Step 20
   -- Grow the search snake
   -----------------------------------------------------------------------------
   boo_forwards  := TRUE;
   boo_backwards := TRUE;
   
   WHILE boo_forwards AND boo_backwards
   LOOP
      /* FORWARDS */
      SELECT
       ARRAY_AGG(a.edge_id)
      ,ARRAY_AGG(a.interior_side)
      ,ARRAY_AGG(a.start_node_id)
      ,ARRAY_AGG(a.end_node_id)
      ,ARRAY_AGG(a.shape)
      INTO
       ary_edge_id
      ,ary_interior_side
      ,ary_start_node_id
      ,ary_end_node_id
      ,ary_shape
      FROM (
         SELECT
          aa.edge_id
         ,CASE
          WHEN int_snake_end_id = aa.start_node_id
          THEN
            aa.interior_side
          ELSE
            CASE
            WHEN aa.interior_side = 'R'
            THEN
              'L'::VARCHAR(1)
            ELSE
              'R'::VARCHAR(1)
            END
          END AS interior_side
         ,CASE
          WHEN int_snake_end_id = aa.start_node_id
          THEN
            aa.start_node_id
          ELSE
            aa.end_node_id
          END AS start_node_id
         ,CASE
          WHEN int_snake_end_id = aa.start_node_id
          THEN
            aa.end_node_id
          ELSE
            aa.start_node_id
          END AS end_node_id
         ,CASE
          WHEN int_snake_end_id = aa.start_node_id
          THEN
            aa.shape
          ELSE
            public.ST_REVERSE(aa.shape)
          END AS shape
         FROM
         tmp_delineation_edges aa
         WHERE (
               ( int_snake_end_id = aa.start_node_id AND aa.interior_side  = str_snake_interior )
            OR ( int_snake_end_id = aa.end_node_id   AND aa.interior_side <> str_snake_interior )
         ) 
         AND aa.edge_id <> ALL(ary_snake_body)            
      ) a;
      
      IF p_debug
      THEN
         RAISE WARNING 'searching forwards %',ary_edge_id;
         
      END IF;
      
      IF ARRAY_LENGTH(ary_edge_id,1) = 1
      THEN
         int_snake_end_id := ary_end_node_id[1];
         sdo_snake_shape  := public.ST_MAKELINE(sdo_snake_shape,ary_shape[1]);
         ary_snake_body   := ARRAY_APPEND(ary_snake_body,ary_edge_id[1]);
         
         IF p_debug
         THEN
            RAISE WARNING ' forwards edge % at node % interior %',ary_edge_id[1],int_snake_end_id,ary_interior_side[1];
         
         END IF;

      ELSIF ARRAY_LENGTH(ary_edge_id,1) > 1
      THEN
         int_best_choice := cipsrv_engine.edgescheck(
             p_node_id         := int_snake_end_id
            ,p_edge_candidates := ary_edge_id
            ,p_interior        := str_snake_interior
            ,p_topology        := p_topology
            ,p_debug           := p_debug
         );
         
         int_snake_end_id := ary_end_node_id[int_best_choice];
         sdo_snake_shape  := public.ST_MAKELINE(sdo_snake_shape,ary_shape[int_best_choice]);
         ary_snake_body   := ARRAY_APPEND(ary_snake_body,ary_edge_id[int_best_choice]);
         
         IF p_debug
         THEN
            RAISE WARNING ' forwards edge % at node % interior %',ary_edge_id[int_best_choice],int_snake_end_id,ary_interior_side[int_best_choice];
         
         END IF;
      
      ELSE
         boo_forwards := FALSE;
      
      END IF;
      
      /* BACKWARDS */
      SELECT
       ARRAY_AGG(a.edge_id)
      ,ARRAY_AGG(a.interior_side)
      ,ARRAY_AGG(a.start_node_id)
      ,ARRAY_AGG(a.end_node_id)
      ,ARRAY_AGG(a.shape)
      INTO
       ary_edge_id
      ,ary_interior_side
      ,ary_start_node_id
      ,ary_end_node_id
      ,ary_shape
      FROM (
         SELECT
          aa.edge_id
         ,CASE
          WHEN int_snake_start_id = aa.end_node_id
          THEN
            aa.interior_side
          ELSE
            CASE
            WHEN aa.interior_side = 'R'
            THEN
              'L'::VARCHAR(1)
            ELSE
              'R'::VARCHAR(1)
            END
          END AS interior_side
         ,CASE
          WHEN int_snake_start_id = aa.end_node_id
          THEN
            aa.start_node_id
          ELSE
            aa.end_node_id
          END AS start_node_id
         ,CASE
          WHEN int_snake_start_id = aa.end_node_id
          THEN
            aa.end_node_id
          ELSE
            aa.start_node_id
          END AS end_node_id
         ,CASE
          WHEN int_snake_start_id = aa.end_node_id
          THEN
            aa.shape
          ELSE
            public.ST_REVERSE(aa.shape)
          END AS shape
         FROM
         tmp_delineation_edges aa
         WHERE (
               ( int_snake_start_id = aa.end_node_id   AND aa.interior_side  = str_snake_interior )
            OR ( int_snake_start_id = aa.start_node_id AND aa.interior_side <> str_snake_interior )
         ) 
         AND aa.edge_id <> ALL(ary_snake_body)            
      ) a;
      
      IF p_debug
      THEN
         RAISE WARNING 'searching backwards %',ary_edge_id;
         
      END IF;
      
      IF ARRAY_LENGTH(ary_edge_id,1) = 1
      THEN
         int_snake_start_id := ary_start_node_id[1];
         sdo_snake_shape    := public.ST_MAKELINE(ary_shape[1],sdo_snake_shape);
         ary_snake_body     := ARRAY_APPEND(ary_snake_body,ary_edge_id[1]);
         
         IF p_debug
         THEN
            RAISE WARNING ' backwards edge % at node % interior %',ary_edge_id[1],int_snake_start_id,ary_interior_side[1];
         
         END IF;
         
      ELSIF ARRAY_LENGTH(ary_edge_id,1) > 1
      THEN
         int_best_choice := cipsrv_engine.edgescheck(
             p_node_id         := int_snake_start_id
            ,p_edge_candidates := ary_edge_id
            ,p_interior        := str_snake_interior
            ,p_topology        := p_topology
            ,p_debug           := p_debug
         );
         
         int_snake_start_id := ary_start_node_id[int_best_choice];
         sdo_snake_shape    := public.ST_MAKELINE(ary_shape[int_best_choice],sdo_snake_shape);
         ary_snake_body     := ARRAY_APPEND(ary_snake_body,ary_edge_id[int_best_choice]);
         
         IF p_debug
         THEN
            RAISE WARNING ' backwards edge % at node % interior %',ary_edge_id[int_best_choice],int_snake_start_id,ary_interior_side[int_best_choice];
         
         END IF;
      
      ELSE
         boo_backwards := FALSE;
      
      END IF;
      
      int_sanity := int_sanity + 1;
      
      IF int_sanity > 50000
      THEN
         RAISE EXCEPTION 'sanity check';
      
      END IF;
      
   END LOOP;
   
   -----------------------------------------------------------------------------
   -- Test for completed ring
   -----------------------------------------------------------------------------
   IF int_snake_start_id = int_snake_end_id
   THEN      
      IF p_debug
      THEN
         RAISE WARNING ' ring complete';
         
      END IF;
      
      boo_ccw := public.ST_ISPOLYGONCCW(public.ST_MAKEPOLYGON(sdo_snake_shape));
      
      IF boo_ccw AND str_snake_interior = 'L'
      OR NOT boo_ccw AND str_snake_interior = 'R'
      THEN
         str_ring_type := 'E';
         
      ELSE
         str_ring_type := 'I';
         
      END IF;
      
      INSERT INTO tmp_delineation_rings(
          ring_id
         ,ring_type
         ,shape
      ) VALUES (
          int_edge_id
         ,str_ring_type
         ,sdo_snake_shape
      );
      
      DELETE FROM tmp_delineation_edges
      WHERE edge_id = ANY(ary_snake_body);
   
   -----------------------------------------------------------------------------
   -- Scrunch the edges
   -----------------------------------------------------------------------------
   ELSE
      IF p_debug
      THEN
         RAISE WARNING ' ring not complete';
         
      END IF;
      
      DELETE FROM tmp_delineation_edges
      WHERE edge_id = ANY(ary_snake_body);
      
      INSERT INTO tmp_delineation_edges(
          edge_id
         ,interior_side
         ,start_node_id
         ,end_node_id
         ,shape 
         ,touch_count
      ) VALUES (
          int_edge_id
         ,str_snake_interior
         ,int_snake_start_id
         ,int_snake_end_id
         ,sdo_snake_shape
         ,int_touch_count + 1
      );
   
   END IF;
   
   RETURN TRUE;

END;
$BODY$
LANGUAGE plpgsql;

DO $$DECLARE 
   a VARCHAR;b VARCHAR;
BEGIN
   SELECT p.oid::regproc,pg_get_function_identity_arguments(p.oid)
   INTO a,b FROM pg_catalog.pg_proc p LEFT JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
   WHERE p.oid::regproc::text = 'cipsrv_engine.edges2rings';
   IF b IS NOT NULL THEN 
   EXECUTE FORMAT('ALTER FUNCTION %s(%s) OWNER TO cipsrv',a,b);
   EXECUTE FORMAT('GRANT EXECUTE ON FUNCTION %s(%s) TO PUBLIC',a,b);
   ELSE
   IF a IS NOT NULL THEN 
   EXECUTE FORMAT('ALTER FUNCTION %s OWNER TO cipsrv',a);
   EXECUTE FORMAT('GRANT EXECUTE ON FUNCTION %s TO PUBLIC',a);
   ELSE RAISE EXCEPTION 'prob'; 
   END IF;END IF;
END$$

