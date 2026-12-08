package com.github.ibm.mapepire.requests;

import java.sql.CallableStatement;
import java.sql.ParameterMetaData;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedList;

import com.github.ibm.mapepire.DataStreamProcessor;
import com.github.ibm.mapepire.http.BlobStore;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;

public class PreparedExecute extends BlockRetrievableRequest {

    private final PrepareSql m_prev;

    public PreparedExecute(final DataStreamProcessor _io, final JsonObject _reqObj, final PrepareSql _prev) {
        super(_io, _prev.getSystemConnection(), _reqObj);
        m_prev = _prev;
    }

    @Override
    protected void go() throws Exception {
        JsonArray parms = super.getRequestField("parameters").getAsJsonArray();
        boolean isBatch = !parms.isEmpty() && parms.get(0).isJsonArray();
        boolean hasResultSet = false;
        long batchUpdateCount = 0;

        PreparedStatement stmt = m_prev.getStatement();
        beginStatement(stmt);
        try {
        if (isBatch) {
            JsonArray arr = parms.getAsJsonArray();
            int batch_ops_added = 0;
            for (int i = 0; i < arr.size(); i++) {
                addJsonArrayParameters(stmt, arr.get(i).getAsJsonArray());
                m_prev.getStatement().addBatch();
            }
            batch_ops_added += arr.size();
            addReplyData("batch_added", batch_ops_added);
            long updateCount[] = stmt.executeLargeBatch();
            batchUpdateCount = Arrays.stream(updateCount).sum();
        } else{
            if (parms != null) {
                addJsonArrayParameters(stmt, parms.getAsJsonArray());
            }
            hasResultSet = stmt.execute();
        }
        } catch (final SQLException _e) {
            noteInterruption(_e);
            throw _e;
        } finally {
            endStatement();
        }

        if (hasResultSet) {
            this.m_rs = stmt.getResultSet();
        } else {
            m_isDone = true;
        }
        m_prev.executed(this);
        if (hasResultSet) {
            final int numRows = super.getRequestFieldInt("rows", 1000);
            addReplyData("has_results", true);
            addReplyData("update_count", stmt.getLargeUpdateCount());
            addReplyData("metadata", getResultMetaDataForResponse());
            addReplyData("data", getNextDataBlock(numRows));
            addReplyData("output_parms", getOutputParms(stmt));
            addReplyData("is_done", isDone());
        } else {
            addReplyData("data", new LinkedList<Object>());
            addReplyData("has_results", false);
            addReplyData("update_count", batchUpdateCount != 0 ? batchUpdateCount : stmt.getLargeUpdateCount());
            addReplyData("output_parms", getOutputParms(stmt));
            addReplyData("is_done", true);
        }
    }

    private void addJsonArrayParameters(PreparedStatement stmt, JsonArray arr) throws SQLException {
        final boolean isIBMi = getSystemConnection().isIBMi();
        for (int i = 1; i <= arr.size(); ++i) {
            JsonElement element = arr.get(-1 + i);
            if (element.isJsonNull()) {
                stmt.setNull(i, Types.NULL);
            } else {
                if (stmt instanceof CallableStatement
                        && ParameterMetaData.parameterModeOut == stmt.getParameterMetaData().getParameterMode(i)) {
                    ((CallableStatement) stmt).registerOutParameter(i, stmt.getParameterMetaData().getParameterType(i));
                } else if (stmt instanceof CallableStatement
                        && ParameterMetaData.parameterModeInOut == stmt.getParameterMetaData().getParameterMode(i)) {
                    ((CallableStatement) stmt).registerOutParameter(i, stmt.getParameterMetaData().getParameterType(i));
                    setParameterValue(stmt, i, element, isIBMi);
                } else {
                    setParameterValue(stmt, i, element, isIBMi);
                }
            }
        }
    }

    /**
     * Bind one parameter from its JSON text. Db2 for i converts a string to the parameter's type on its own, so on
     * IBM i every non-binary value is bound with {@code setString}, as before. Other drivers can be strict (pgjdbc
     * sends a string as {@code varchar}, and PostgreSQL then has no {@code integer = varchar} operator), so there the
     * value is bound with {@code setObject} and the parameter's {@link Types} code, and the driver converts it. A
     * driver that cannot describe its parameters (MySQL Connector/J by default) gets the value in the JSON type it
     * arrived as: a number as a number, a boolean as a boolean, anything else as a string.
     */
    private static void setParameterValue(PreparedStatement stmt, int i, JsonElement element, boolean isIBMi) throws SQLException {
        final String value = element.getAsString();
        int paramType;
        try {
            paramType = stmt.getParameterMetaData().getParameterType(i);
        } catch (final SQLException _e) {
            if (isIBMi) {
                throw _e;
            }
            setUntypedValue(stmt, i, element);
            return;
        }
        switch (paramType) {
            case Types.BLOB:
            case Types.BINARY:
            case Types.VARBINARY:
            case Types.LONGVARBINARY: {
                byte[] bytes = Base64.getDecoder().decode(value);
                if (bytes.length > BlobStore.MEMORY_THRESHOLD_BYTES) {
                    // Stream large blobs directly to avoid double-buffering in heap
                    stmt.setBinaryStream(i, new java.io.ByteArrayInputStream(bytes), bytes.length);
                } else {
                    stmt.setBytes(i, bytes);
                }
                break;
            }
            // Character LOBs — pass through as a plain string. Explicit cases here
            // make intent clear and protect the default branch from future changes.
            case Types.CLOB:
            case Types.NCLOB:
            case Types.LONGVARCHAR:
            case Types.LONGNVARCHAR:
                stmt.setString(i, value);
                break;
            default:
                if (isIBMi) {
                    stmt.setString(i, value);
                } else {
                    stmt.setObject(i, value, paramType);
                }
                break;
        }
    }

    private static void setUntypedValue(PreparedStatement stmt, int i, JsonElement element) throws SQLException {
        if (element.isJsonPrimitive() && element.getAsJsonPrimitive().isBoolean()) {
            stmt.setBoolean(i, element.getAsBoolean());
        } else if (element.isJsonPrimitive() && element.getAsJsonPrimitive().isNumber()) {
            final java.math.BigDecimal n = element.getAsBigDecimal();
            if (n.scale() <= 0 && n.compareTo(java.math.BigDecimal.valueOf(Long.MAX_VALUE)) <= 0
                    && n.compareTo(java.math.BigDecimal.valueOf(Long.MIN_VALUE)) >= 0) {
                stmt.setLong(i, n.longValueExact());
            } else {
                stmt.setBigDecimal(i, n);
            }
        } else {
            stmt.setString(i, element.getAsString());
        }
    }

}
