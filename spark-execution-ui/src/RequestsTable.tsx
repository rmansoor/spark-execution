import { useMemo, useState } from 'react';
import { cancelRequest } from './api';
import {
  HvTable,
  HvTableBody,
  HvTableCell,
  HvTableContainer,
  HvTableHead,
  HvTableHeader,
  HvTableRow,
  HvTag,
  HvTypography,
  HvInput,
  HvButton,
  HvDialog,
  HvDialogTitle,
  HvDialogContent,
  HvDialogActions,
} from '@hitachivantara/uikit-react-core';
import { RequestInfo } from './types';

interface RequestsTableProps {
  readonly requests: readonly RequestInfo[];
  readonly isAdmin?: boolean;
}

type TagColor =
  | 'neutral'
  | 'positive'
  | 'negative'
  | 'warning'
  | 'neutral_inverted'
  | undefined;

function getStatusTagColor(stateName: string | undefined): TagColor {
  if (!stateName) return 'neutral';
  const state = stateName.toUpperCase();
  
  switch (state) {
    // Pending/Initial states
    case 'CONNECTED':
    case 'SUBMITTED':
      return 'warning';
    
    // Running state
    case 'RUNNING':
      return 'positive';
    
    // Success state
    case 'FINISHED':
      return 'neutral_inverted';
    
    // Failure/Unknown states
    case 'UNKNOWN':
    case 'FAILED':
    case 'KILLED':
    case 'LOST':
      return 'negative';
    
    default:
      return 'neutral';
  }
}

function getAppId(request: RequestInfo): string {
  return request.sparkApp?.appId || request.requestUUID;
}

function getRequestUUID(request: RequestInfo): string {
  return request.requestUUID;
}

function getJobName(request: RequestInfo): string {
  return request.sparkConfig?.['spark.app.name'] ?? 'N/A';
}

function getSparkMaster(request: RequestInfo): string {
  return request.sparkConfig?.['spark.master'] ?? 'N/A';
}

function getStatusName(request: RequestInfo): string {
  return request.sparkApp?.state?.name?.toUpperCase() || 'UNKNOWN';
}

function isFailed(request: RequestInfo): boolean {
  if (request.stopReasonInfo?.status) return request.stopReasonInfo.status !== 'SUCCESS';
  const driverClose = request.endpoints?.driver?.closeReason;
  const clientClose = request.endpoints?.client?.closeReason;
  const driverCode = driverClose?.closeCode;
  const clientCode = clientClose?.closeCode;
  return (
    (driverCode !== undefined && driverCode !== 1000) ||
    (clientCode !== undefined && clientCode !== 1000)
  );
}

function hasCompletionMessage(request: RequestInfo): boolean {
  if (request.stopReasonInfo?.reasonPhrase || request.stopReasonInfo?.errorMessage) return true;
  const driverClose = request.endpoints?.driver?.closeReason;
  const clientClose = request.endpoints?.client?.closeReason;
  return !!(driverClose?.reasonPhrase || clientClose?.reasonPhrase);
}

function getCompletionMessage(request: RequestInfo): string {
  const parts: string[] = [];
  if (request.stopReasonInfo?.reasonPhrase) parts.push(request.stopReasonInfo.reasonPhrase);
  if (request.stopReasonInfo?.errorMessage) parts.push(request.stopReasonInfo.errorMessage);
  if (parts.length > 0) return parts.join(': ');
  // fallback for requests without stopReasonInfo (e.g. active requests)
  const driverClose = request.endpoints?.driver?.closeReason;
  if (driverClose?.reasonPhrase) return driverClose.reasonPhrase;
  const clientClose = request.endpoints?.client?.closeReason;
  if (clientClose?.reasonPhrase) return clientClose.reasonPhrase;
  return '';
}

function formatTime(time: Date | string | null | undefined): string {
  if (!time) return '—';
  const date = time instanceof Date ? time : new Date(time);
  if (isNaN(date.getTime())) return '—';
  return date.toLocaleString();
}

const baseColumns = [
  { label: 'App ID', accessor: 'appId', sortable: true },
  { label: 'App Name (Job Name)', accessor: 'jobName', sortable: true },
  { label: 'Start Time', accessor: 'startTime', sortable: true },
  { label: 'Completed Time', accessor: 'completedTime', sortable: true },
  { label: 'Status', accessor: 'status', sortable: true },
  { label: 'Spark Master', accessor: 'sparkMaster', sortable: true },
  { label: 'Message', accessor: 'message', sortable: false },
];

type SortDirection = 'asc' | 'desc' | null;

export default function RequestsTable({ requests, isAdmin = false }: RequestsTableProps) {
  const columns = useMemo(() =>
    isAdmin ? [...baseColumns, { label: 'Actions', accessor: 'actions', sortable: false }] : baseColumns,
    [isAdmin]
  );
  const [searchTerm, setSearchTerm] = useState('');
  const [sortColumn, setSortColumn] = useState<string | null>(null);
  const [sortDirection, setSortDirection] = useState<SortDirection>(null);

  // Cancel confirmation state
  const [cancelConfirmOpen, setCancelConfirmOpen] = useState(false);
  const [selectedRequestUUID, setSelectedRequestUUID] = useState<string | null>(null);
  const [cancelResponse, setCancelResponse] = useState<{ message: string; success: boolean } | null>(null);
  const [isCancelling, setIsCancelling] = useState(false);

  const handleSort = (accessor: string, sortable: boolean) => {
    if (!sortable) return;
    
    if (sortColumn === accessor) {
      if (sortDirection === 'asc') {
        setSortDirection('desc');
      } else if (sortDirection === 'desc') {
        setSortDirection(null);
        setSortColumn(null);
      }
    } else {
      setSortColumn(accessor);
      setSortDirection('asc');
    }
  };

  const handleCancelClick = (requestUUID: string) => {
    setSelectedRequestUUID(requestUUID);
    setCancelConfirmOpen(true);
  };

  const handleConfirmCancel = async () => {
    if (!selectedRequestUUID) return;

    setIsCancelling(true);
    try {
      await cancelRequest( selectedRequestUUID );
      setCancelResponse({
        message: 'Request cancelled successfully',
        success: true,
      });
    } catch (error) {
      setCancelResponse({
        message: `Error: ${error instanceof Error ? error.message : 'Unknown error'}`,
        success: false,
      });
    } finally {
      setIsCancelling(false);
      setCancelConfirmOpen(false);
      setSelectedRequestUUID(null);
    }
  };

  const handleCloseCancelConfirm = () => {
    if (!isCancelling) {
      setCancelConfirmOpen(false);
      setSelectedRequestUUID(null);
    }
  };

  const handleCloseResponse = () => {
    setCancelResponse(null);
  };

  const filteredAndSortedRequests = useMemo(() => {
    let filtered = requests;

    // Apply search filter
    if (searchTerm) {
      const term = searchTerm.toLowerCase();
      filtered = requests.filter((request) => {
        const appId = getAppId(request).toLowerCase();
        const jobName = getJobName(request).toLowerCase();
        const status = (request.sparkApp?.state?.name || 'UNKNOWN').toLowerCase();
        const sparkMaster = getSparkMaster(request).toLowerCase();
        const message = getCompletionMessage(request).toLowerCase();

        return (
          appId.includes(term) ||
          jobName.includes(term) ||
          status.includes(term) ||
          sparkMaster.includes(term) ||
          message.includes(term)
        );
      });
    }

    // Apply sorting
    if (sortColumn && sortDirection) {
      filtered = [...filtered].sort((a, b) => {
        let aValue: any;
        let bValue: any;

        switch (sortColumn) {
          case 'appId':
            aValue = getAppId(a);
            bValue = getAppId(b);
            break;
          case 'jobName':
            aValue = getJobName(a);
            bValue = getJobName(b);
            break;
          case 'startTime':
            aValue = a.startTime ? new Date(a.startTime).getTime() : 0;
            bValue = b.startTime ? new Date(b.startTime).getTime() : 0;
            break;
          case 'completedTime':
            aValue = a.completedTime ? new Date(a.completedTime).getTime() : 0;
            bValue = b.completedTime ? new Date(b.completedTime).getTime() : 0;
            break;
          case 'status':
            aValue = a.sparkApp?.state?.name || 'UNKNOWN';
            bValue = b.sparkApp?.state?.name || 'UNKNOWN';
            break;
          case 'sparkMaster':
            aValue = getSparkMaster(a);
            bValue = getSparkMaster(b);
            break;
          default:
            return 0;
        }

        if (aValue < bValue) return sortDirection === 'asc' ? -1 : 1;
        if (aValue > bValue) return sortDirection === 'asc' ? 1 : -1;
        return 0;
      });
    }

    return filtered;
  }, [requests, searchTerm, sortColumn, sortDirection]);

  return (
    <div>
      <div style={{ marginBottom: '16px' }}>
        <HvInput
          label="Search"
          placeholder="Search by App ID, Job Name, Status, Spark Master, or Message..."
          value={searchTerm}
          onChange={(_, value) => setSearchTerm(value)}
          style={{ maxWidth: '500px' }}
        />
      </div>
      <HvTableContainer>
        <HvTable>
          <HvTableHead>
            <HvTableRow>
              {columns.map((col) => (
                <HvTableHeader 
                  key={col.accessor}
                  onClick={() => handleSort(col.accessor, col.sortable)}
                  style={{ 
                    cursor: col.sortable ? 'pointer' : 'default',
                    userSelect: 'none'
                  }}
                >
                  {col.label}
                  {col.sortable && sortColumn === col.accessor && (
                    <span style={{ marginLeft: '4px' }}>
                      {sortDirection === 'asc' ? '↑' : '↓'}
                    </span>
                  )}
                </HvTableHeader>
              ))}
            </HvTableRow>
          </HvTableHead>
          <HvTableBody>
            {filteredAndSortedRequests.map((request) => (
            <HvTableRow key={request.requestUUID} hover>
              <HvTableCell>
                <HvTypography variant="caption1" style={{ fontFamily: 'monospace' }}>
                  {getAppId(request)}
                </HvTypography>
              </HvTableCell>
              <HvTableCell>{getJobName(request)}</HvTableCell>
              <HvTableCell>{formatTime(request.startTime)}</HvTableCell>
              <HvTableCell>{formatTime(request.completedTime)}</HvTableCell>
              <HvTableCell>
                <HvTag
                  label={getStatusName(request)}
                  color={getStatusTagColor(getStatusName(request))}
                  type="semantic"
                />
              </HvTableCell>
              <HvTableCell>{getSparkMaster(request)}</HvTableCell>
              <HvTableCell>
                {hasCompletionMessage(request) ? (
                  <HvTypography
                    variant="caption1"
                    title={getCompletionMessage(request)}
                    style={{
                      color: isFailed(request) ? 'var(--color-negative)' : 'var(--color-positive)',
                      maxWidth: '300px',
                      overflow: 'hidden',
                      textOverflow: 'ellipsis',
                      whiteSpace: 'nowrap',
                      display: 'block',
                      cursor: 'default',
                    }}
                  >
                    {getCompletionMessage(request)}
                  </HvTypography>
                ) : (
                  <HvTypography variant="caption1">—</HvTypography>
                )}
              </HvTableCell>
              {isAdmin && (
                <HvTableCell>
                  {request.sparkApp?.state && !request.sparkApp.state.isFinal && getRequestUUID(request) ? (
                    <HvButton 
                      variant="secondaryGhost"
                      onClick={() => handleCancelClick(getRequestUUID(request))}
                    >
                      Cancel
                    </HvButton>
                  ) : null}
                </HvTableCell>
              )}
            </HvTableRow>
          ))}
        </HvTableBody>
      </HvTable>
    </HvTableContainer>

    {/* Cancel Confirmation Dialog */}
    <HvDialog open={cancelConfirmOpen} onClose={handleCloseCancelConfirm}>
      <HvDialogTitle>Confirm Cancel Request</HvDialogTitle>
      <HvDialogContent>
        <HvTypography>
          Are you sure you want to cancel this request?
        </HvTypography>
      </HvDialogContent>
      <HvDialogActions>
        <HvButton 
          variant="primary" 
          onClick={() => handleCloseCancelConfirm()}
          disabled={isCancelling}
        >
          No, Keep Running
        </HvButton>
        <HvButton 
          variant="primary" 
          onClick={handleConfirmCancel}
          disabled={isCancelling}
        >
          {isCancelling ? 'Cancelling...' : 'Yes, Cancel Request'}
        </HvButton>
      </HvDialogActions>
    </HvDialog>

    {/* Cancel Response Dialog */}
    {cancelResponse && (
      <HvDialog open={true} onClose={handleCloseResponse}>
        <HvDialogTitle>
          {cancelResponse.success ? 'Success' : 'Error'}
        </HvDialogTitle>
        <HvDialogContent>
          <HvTypography
            style={{
              color: cancelResponse.success 
                ? 'var(--color-positive)' 
                : 'var(--color-negative)',
            }}
          >
            {cancelResponse.message}
          </HvTypography>
        </HvDialogContent>
        <HvDialogActions>
          <HvButton variant="primary" onClick={handleCloseResponse}>
            Close
          </HvButton>
        </HvDialogActions>
      </HvDialog>
    )}
    </div>
  );
}
