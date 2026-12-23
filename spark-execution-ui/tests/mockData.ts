import { RequestInfo, RequestsV1Response } from '../src/types';

export const mockRequest1: RequestInfo = {
  requestUUID: '533d4921-0891-499e-ba7d-f1bbacdb2945',
  endpoints: {
    driver: {
      session: {
        id: '1',
      },
      closeReason: null,
    },
    client: {
      session: {
        id: '0',
      },
      closeReason: {
        closeCode: 1000,
        reasonPhrase: 'Transformation Complete Successfully',
      },
    },
  },
  sparkApp: {
    appId: 'local-1771590994682',
    state: {
      name: 'FINISHED',
      isFinal: true,
    },
  },
  sparkConfig: {
    'spark.app.name': 'Transformation test123',
    'spark.master': 'local[*]',
  },
  startTime: new Date('2026-02-20T12:36:09.664+00:00'),
  completedTime: new Date('2026-02-20T12:37:04.542+00:00'),
  stopReasonInfo: {
    status: 'SUCCESS',
    reasonPhrase: 'Transformation Complete Successfully',
    errorMessage: null,
  },
};

export const mockRequest2: RequestInfo = {
  requestUUID: '622e5a32-1902-510f-cb8e-g2ccbdec3a56',
  endpoints: {
    driver: {
      session: {
        id: '2',
      },
      closeReason: null,
    },
    client: {
      session: {
        id: '1',
      },
      closeReason: {
        closeCode: 1001,
        reasonPhrase: 'Process failed with error',
      },
    },
  },
  sparkApp: {
    appId: 'local-1771591095783',
    state: {
      name: 'FAILED',
      isFinal: true,
    },
  },
  sparkConfig: {
    'spark.app.name': 'Data Processing Job',
    'spark.master': 'local[4]',
    'spark.executor.memory': '2g',
  },
  startTime: new Date('2026-02-20T13:00:00.000+00:00'),
  completedTime: new Date('2026-02-20T13:05:30.000+00:00'),
  stopReasonInfo: {
    status: 'FAILED',
    reasonPhrase: 'Error executing transformation',
    errorMessage: 'org.pentaho.di.engine.api.remote.ExecutionException: java.net.UnknownHostException: FAILURE',
  },
};

export const mockRequest3: RequestInfo = {
  requestUUID: '733f6b43-2013-621g-dc9f-h3ddbeff4b67',
  endpoints: {
    driver: {
      session: {
        id: '3',
      },
      closeReason: null,
    },
    client: {
      session: null,
      closeReason: null,
    },
  },
  sparkApp: {
    appId: 'local-1771591196884',
    state: {
      name: 'RUNNING',
      isFinal: false,
    },
  },
  sparkConfig: {
    'spark.app.name': 'ETL Pipeline',
    'spark.master': 'yarn',
  },
  startTime: new Date('2026-02-20T14:00:00.000+00:00'),
  completedTime: null,
};

export const mockActiveResponse: RequestsV1Response = {
  success: true,
  type: 'active',
  requests: [mockRequest3],
  version: '1.0.0',
};

export const mockHistoryResponse: RequestsV1Response = {
  success: true,
  type: 'history',
  requests: [mockRequest1, mockRequest2],
  version: '1.0.0',
};

export const mockEmptyResponse: RequestsV1Response = {
  success: true,
  type: 'history',
  requests: [],
  version: '1.0.0',
};
