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

CREATE OR REPLACE FUNCTION cipsrv_engine.edgescheck(
    IN  p_node_id         BIGINT
   ,IN  p_edge_candidates BIGINT[]
   ,IN  p_interior        VARCHAR
   ,IN  p_topology        VARCHAR
   ,IN  p_debug           BOOLEAN DEFAULT FALSE
)
RETURNS INTEGER
VOLATILE
AS $BODY$ 
DECLARE
   rec topology.getfaceedges_returntype;
   ary_edges   BIGINT[];
   
BEGIN

   IF ARRAY_LENGTH(p_edge_candidates,1) = 1
   THEN
      RETURN p_edge_candidates[1];
      
   END IF;
   
   -- Edges come back in clockwise order
   FOR rec IN SELECT * FROM topology.GetNodeEdges(p_topology,p_node_id)
   LOOP
      ary_edges := ARRAY_APPEND(ary_edges,ABS(rec.edge));
   
   END LOOP;
   
   IF p_debug
   THEN
      RAISE WARNING 'node % interior %',p_node_id,p_interior;
      RAISE WARNING 'node edges % ',ary_edges;
   
   END IF;

   IF p_interior = 'L'
   THEN
      <<outer>>
      FOR i IN ARRAY_LOWER(ary_edges,1) .. ARRAY_UPPER(ary_edges,1)
      LOOP
         <<inner>>
         FOR j IN ARRAY_LOWER(p_edge_candidates,1) .. ARRAY_UPPER(p_edge_candidates,1)
         LOOP
            IF p_debug
            THEN
               RAISE WARNING 'checking % = % ',p_edge_candidates[j],ary_edges[i];
            
            END IF;
   
            IF p_edge_candidates[j] = ary_edges[i]
            THEN
               RETURN j;
               
            END IF;
            
         END LOOP inner;
         
      END LOOP outer;      
   
   ELSIF p_interior = 'R'
   THEN
      <<outer>>
      FOR i IN REVERSE ARRAY_UPPER(ary_edges,1) .. ARRAY_LOWER(ary_edges,1)
      LOOP
         <<inner>>
         FOR j IN ARRAY_LOWER(p_edge_candidates,1) .. ARRAY_UPPER(p_edge_candidates,1)
         LOOP
            IF p_debug
            THEN
               RAISE WARNING 'checking % = % ',p_edge_candidates[j],ary_edges[i];
            
            END IF;
            
            IF p_edge_candidates[j] = ary_edges[i]
            THEN
               RETURN j;
            
            END IF;
                     
         END LOOP inner;

      END LOOP outer;
   
   ELSE
      RAISE EXCEPTION 'err';
      
   END IF;

   RAISE EXCEPTION 'err';
   
END;
$BODY$
LANGUAGE plpgsql;

DO $$DECLARE 
   a VARCHAR;b VARCHAR;
BEGIN
   SELECT p.oid::regproc,pg_get_function_identity_arguments(p.oid)
   INTO a,b FROM pg_catalog.pg_proc p LEFT JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
   WHERE p.oid::regproc::text = 'cipsrv_engine.edgescheck';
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