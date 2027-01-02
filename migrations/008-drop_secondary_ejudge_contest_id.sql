-- Nothing reads secondary_ejudge_contest_id. Run only after every service that
-- maps mdl_ejudge_problem (rmatics, rmatics-back and its admin, /py) has been
-- deployed without the column: older code selects it and will fail.
ALTER TABLE moodle.mdl_ejudge_problem DROP COLUMN secondary_ejudge_contest_id;
