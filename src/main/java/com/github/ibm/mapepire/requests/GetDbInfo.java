package com.github.ibm.mapepire.requests;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.SQLException;

import com.github.ibm.mapepire.ClientRequest;
import com.github.ibm.mapepire.DataStreamProcessor;
import com.github.ibm.mapepire.SystemConnection;
import com.google.gson.JsonObject;

/**
 * The {@code dbinfo} request: what the driver's {@link DatabaseMetaData} says about the database and its SQL, so that
 * a client that does not know the engine can learn its name, version, identifier rules and the current user, schema
 * and catalog. A fact that the driver cannot give is {@code null} in the reply rather than an error, because many
 * drivers leave parts of {@link DatabaseMetaData} unimplemented.
 */
public class GetDbInfo extends ClientRequest {

    public GetDbInfo(final DataStreamProcessor _io, final SystemConnection _conn, final JsonObject _reqObj) {
        super(_io, _conn, _reqObj);
    }

    private interface Fact<T> {
        T get() throws SQLException;
    }

    private static <T> T orNull(final Fact<T> _fact) {
        try {
            return _fact.get();
        } catch (final SQLException | RuntimeException | AbstractMethodError _e) {
            return null;
        }
    }

    @Override
    protected void go() throws Exception {
        final Connection conn = getSystemConnection().getJdbcConnection();
        final DatabaseMetaData md = conn.getMetaData();
        addReplyData("product", orNull(md::getDatabaseProductName));
        addReplyData("product_version", orNull(md::getDatabaseProductVersion));
        addReplyData("driver", orNull(md::getDriverName));
        addReplyData("driver_version", orNull(md::getDriverVersion));
        addReplyData("user", orNull(md::getUserName));
        addReplyData("schema", orNull(conn::getSchema));
        addReplyData("catalog", orNull(conn::getCatalog));
        addReplyData("quote", orNull(md::getIdentifierQuoteString));
        addReplyData("unquoted_case", orNull(() -> md.storesUpperCaseIdentifiers() ? "upper" : md.storesLowerCaseIdentifiers() ? "lower" : "mixed"));
        addReplyData("schemas_in_tables", orNull(md::supportsSchemasInTableDefinitions));
        addReplyData("catalogs_in_tables", orNull(md::supportsCatalogsInTableDefinitions));
        addReplyData("catalog_separator", orNull(md::getCatalogSeparator));
        addReplyData("transactions", orNull(md::supportsTransactions));
        addReplyData("read_only", orNull(conn::isReadOnly));
        addReplyData("keywords", orNull(md::getSQLKeywords));
        addReplyData("numeric_functions", orNull(md::getNumericFunctions));
        addReplyData("string_functions", orNull(md::getStringFunctions));
        addReplyData("time_functions", orNull(md::getTimeDateFunctions));
    }
}
