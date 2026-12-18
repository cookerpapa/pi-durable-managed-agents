DROP TRIGGER IF EXISTS recheck_park ON pma_platform.turns;
CREATE CONSTRAINT TRIGGER recheck_park AFTER INSERT OR UPDATE OF state,stop_requested ON pma_platform.turns
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
EXECUTE FUNCTION pma_platform.check_parked_turn();

CREATE OR REPLACE TRIGGER pause_member AFTER UPDATE OF disabled_at ON pma_platform.tenant_members
    FOR EACH ROW WHEN (OLD.disabled_at IS NULL AND NEW.disabled_at IS NOT NULL)
    EXECUTE FUNCTION pma_platform.pause_member();
