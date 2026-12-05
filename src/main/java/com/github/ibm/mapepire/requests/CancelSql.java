package com.github.ibm.mapepire.requests;

import com.github.ibm.mapepire.ClientRequest;
import com.github.ibm.mapepire.DataStreamProcessor;
import com.github.ibm.mapepire.SystemConnection;
import com.google.gson.JsonObject;

/**
 * The {@code cancel} request: cancel the statement of the request named by {@code cont_id}, which may be an
 * {@code sql}, {@code prepare_sql_execute} or {@code execute} request. The cancelled request answers for itself,
 * with {@code success: false} and {@code cancelled: true}; this request only reports whether its target was still
 * in flight.
 * <p>
 * Like most requests it runs on its own thread, because jt400's {@code Statement.cancel()} blocks until the statement
 * stops, and a cancel on the thread that reads requests would hold up every request behind it.
 */
public class CancelSql extends ClientRequest {

    /** The request to cancel, or {@code null} if it has already finished */
    private final BlockRetrievableRequest m_target;

    public CancelSql(final DataStreamProcessor _io, final SystemConnection _conn, final JsonObject _reqObj, final BlockRetrievableRequest _target) {
        super(_io, _conn, _reqObj);
        m_target = _target;
    }

    @Override
    protected void go() throws Exception {
        addReplyData("running", null != m_target);
        if (null != m_target) {
            addReplyData("executing", m_target.cancel());
        }
    }
}
