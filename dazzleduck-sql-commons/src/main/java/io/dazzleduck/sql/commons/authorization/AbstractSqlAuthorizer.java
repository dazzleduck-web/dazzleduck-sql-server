package io.dazzleduck.sql.commons.authorization;

import com.fasterxml.jackson.databind.JsonNode;
import io.dazzleduck.sql.commons.Transformations;

import java.util.Map;

/**
 * The paged {@link SqlAuthorizer#authorize(String, String, String, JsonNode, Map, long, long)} that
 * every authorizer shares: authorize, then apply the offset and cap the limit.
 *
 * <p>It lives here rather than as a default method of {@link SqlAuthorizer} because a default method
 * makes initializing any implementation initialize the interface first, and the interface's
 * constants are the implementations. Two threads touching the interface and an implementation for
 * the first time at once then waited on each other's class initialization forever. With no default
 * methods the interface depends on the implementations but not the reverse.
 */
public abstract class AbstractSqlAuthorizer implements SqlAuthorizer {

    @Override
    public JsonNode authorize(String user, String database, String schema, JsonNode query,
                              Map<String, String> verifiedClaims, long limit, long offset) throws UnauthorizedException {
        var authorized = authorize(user, database, schema, query, verifiedClaims);
        // Offset first: skipping rows of the query's own bounded result reduces what remains,
        // and the cap is then a ceiling on whatever is left.
        return Transformations.capLimit(Transformations.applyOffset(authorized, offset), limit);
    }
}
