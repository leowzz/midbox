package kafka

// Kafka protocol error codes (Apache Kafka Errors.java).
const (
	ErrNone                      int16 = 0
	ErrOffsetOutOfRange          int16 = 1
	ErrCorruptMessage            int16 = 2
	ErrUnknownTopicOrPartition   int16 = 3
	ErrInvalidFetchSize          int16 = 4
	ErrLeaderNotAvailable        int16 = 5
	ErrNotLeaderOrFollower       int16 = 6
	ErrRequestTimedOut           int16 = 7
	ErrBrokerNotAvailable        int16 = 8
	ErrInvalidMessageSize        int16 = 10
	ErrCoordinatorLoadInProgress int16 = 14
	ErrCoordinatorNotAvailable   int16 = 15
	ErrNotCoordinator            int16 = 16
	ErrInvalidTopicException     int16 = 17
	ErrRecordListTooLarge        int16 = 18
	ErrIllegalGeneration         int16 = 22
	ErrInconsistentGroupProtocol int16 = 23
	ErrInvalidGroupID            int16 = 24
	ErrUnknownMemberID           int16 = 25
	ErrInvalidSessionTimeout     int16 = 26
	ErrRebalanceInProgress       int16 = 27
	ErrUnsupportedVersion        int16 = 35
	ErrTopicAlreadyExists        int16 = 36
	ErrInvalidPartitions         int16 = 37
	ErrInvalidReplicationFactor  int16 = 38
	ErrInvalidConfig             int16 = 40
	ErrInvalidRequest            int16 = 42
	ErrNonEmptyGroup             int16 = 68
	ErrGroupIDNotFound           int16 = 69
	ErrUnsupportedCompression    int16 = 76
	ErrMemberIDRequired          int16 = 79
)

// Kafka API keys supported by the embedded broker.
const (
	APIProduce                 int16 = 0
	APIFetch                   int16 = 1
	APIListOffsets             int16 = 2
	APIMetadata                int16 = 3
	APIOffsetCommit            int16 = 8
	APIOffsetFetch             int16 = 9
	APIFindCoordinator         int16 = 10
	APIJoinGroup               int16 = 11
	APIHeartbeat               int16 = 12
	APILeaveGroup              int16 = 13
	APISyncGroup               int16 = 14
	APIDescribeGroups          int16 = 15
	APIListGroups              int16 = 16
	APISaslHandshake           int16 = 17
	APIApiVersions             int16 = 18
	APICreateTopics            int16 = 19
	APIDeleteTopics            int16 = 20
	APIDeleteRecords           int16 = 21
	APIInitProducerID          int16 = 22
	APIDescribeConfigs         int16 = 32
	APIAlterConfigs            int16 = 33
	APISaslAuthenticate        int16 = 36
	APICreatePartitions        int16 = 37
	APIDeleteGroups            int16 = 42
	APIIncrementalAlterConfigs int16 = 44
	APIDescribeCluster         int16 = 60
)

type apiVersionRange struct {
	Key         int16
	MinVersion  int16
	MaxVersion  int16
	FlexVersion int16 // minimum version using KIP-482 flexible encoding (-1 = none)
}

var supportedAPIs = []apiVersionRange{
	{Key: APIProduce, MinVersion: 0, MaxVersion: 9, FlexVersion: 9},
	{Key: APIFetch, MinVersion: 0, MaxVersion: 11, FlexVersion: -1},
	{Key: APIListOffsets, MinVersion: 0, MaxVersion: 5, FlexVersion: -1},
	{Key: APIMetadata, MinVersion: 0, MaxVersion: 9, FlexVersion: 9},
	{Key: APIOffsetCommit, MinVersion: 0, MaxVersion: 8, FlexVersion: 8},
	{Key: APIOffsetFetch, MinVersion: 0, MaxVersion: 7, FlexVersion: 6},
	{Key: APIFindCoordinator, MinVersion: 0, MaxVersion: 3, FlexVersion: 3},
	{Key: APIJoinGroup, MinVersion: 0, MaxVersion: 7, FlexVersion: 6},
	{Key: APIHeartbeat, MinVersion: 0, MaxVersion: 4, FlexVersion: 4},
	{Key: APILeaveGroup, MinVersion: 0, MaxVersion: 4, FlexVersion: 4},
	{Key: APISyncGroup, MinVersion: 0, MaxVersion: 5, FlexVersion: 4},
	{Key: APIDescribeGroups, MinVersion: 0, MaxVersion: 5, FlexVersion: 5},
	{Key: APIListGroups, MinVersion: 0, MaxVersion: 4, FlexVersion: 3},
	{Key: APISaslHandshake, MinVersion: 1, MaxVersion: 1, FlexVersion: -1},
	{Key: APIApiVersions, MinVersion: 0, MaxVersion: 3, FlexVersion: 3},
	{Key: APICreateTopics, MinVersion: 0, MaxVersion: 5, FlexVersion: 5},
	{Key: APIDeleteTopics, MinVersion: 0, MaxVersion: 5, FlexVersion: 4},
	{Key: APIDeleteRecords, MinVersion: 0, MaxVersion: 2, FlexVersion: 2},
	{Key: APIInitProducerID, MinVersion: 0, MaxVersion: 4, FlexVersion: 2},
	{Key: APIDescribeConfigs, MinVersion: 0, MaxVersion: 4, FlexVersion: 4},
	{Key: APIAlterConfigs, MinVersion: 0, MaxVersion: 2, FlexVersion: 2},
	{Key: APISaslAuthenticate, MinVersion: 0, MaxVersion: 2, FlexVersion: 2},
	{Key: APICreatePartitions, MinVersion: 0, MaxVersion: 3, FlexVersion: 2},
	{Key: APIDeleteGroups, MinVersion: 0, MaxVersion: 2, FlexVersion: 2},
	{Key: APIIncrementalAlterConfigs, MinVersion: 0, MaxVersion: 1, FlexVersion: 1},
	{Key: APIDescribeCluster, MinVersion: 0, MaxVersion: 1, FlexVersion: 0},
}

func isFlexibleRequest(apiKey, apiVersion int16) bool {
	for _, r := range supportedAPIs {
		if r.Key == apiKey {
			return r.FlexVersion >= 0 && apiVersion >= r.FlexVersion
		}
	}
	return false
}
