#!/usr/bin/env python3

import enum
import threading
import smach
import database as db
import database_utils as du
import hash_comm as hc
import zmq_comm_node
import logging
import rospy
import pdb
from std_msgs.msg import Time, String
from mocha_core.msg import SM_state

# - - - - - - - - - - - - - - - - - - - - - - - - - - - - - -
# General configuration variables

# Get the header length from hash_comm
HEADER_LENGTH = hc.TsHeader.HEADER_LENGTH

# When actively polling for an answer or for a changement in variable,
# use this time
CHECK_POLL_TIME = 0.2
CHECK_TRIGGER_TIME = 0.05

# Msg codes that are used during the operation of the communication
# channel. Important: all codes should be CODE_LENGTH characters
CODE_LENGTH = 5


class Comm_msgs(enum.Enum):
    GHEAD = 1
    GDATA = 2
    DENDT = 3
    SERRM = 4

# - - - - - - - - - - - - - - - - - - - - - - - - - - - - - -
""" SMACH states for the synchronization state machine"""


class Idle(smach.State):
    def __init__(self, outer):
        self.outer = outer
        smach.State.__init__(self, outcomes=['to_req_hash',
                                             'to_stopped'])

    def execute(self, userdata):
        self.outer.publishState("Idle Start")
        while (not self.outer.sm_shutdown.is_set() and
               not rospy.is_shutdown()):
            if self.outer.sync.get_state():
                # trigger sync and reset bistable
                self.outer.publishState("Idle to RequestHash")
                return 'to_req_hash'
            rospy.sleep(CHECK_TRIGGER_TIME)
        self.outer.publishState("Idle to Stopped")
        return 'to_stopped'


class RequestHash(smach.State):
    def __init__(self, outer):
        self.outer = outer
        smach.State.__init__(self,
                             output_keys=['out_answer'],
                             outcomes=['to_idle',
                                       'to_req_hash_reply',
                                       'to_stopped'])

    def execute(self, userdata):
        self.outer.publishState("RequestHash Start")
        # Request current comm node
        comm = self.outer.get_comm_node()
        # Ask server for hash
        msg = Comm_msgs.GHEAD.name.encode()
        self.outer.client_answer = None
        comm.connect_send_message(msg)
        # Wait for an answer in a polling fashion
        i = 0
        # Important: the <= is not a typo. We want one iteration more of the
        # loop to wait for the timeout
        while (i <= int(self.outer.client_timeout/CHECK_POLL_TIME)
               and not self.outer.sm_shutdown.is_set()):
            answer = self.outer.client_answer
            if answer is not None:
                rospy.logdebug(f"{comm.this_node} - Channel" +
                               f"- REQUESTHASH: {answer}")
                userdata.out_answer = answer
                self.outer.publishState("RequestHash to Reply")
                return 'to_req_hash_reply'
            rospy.sleep(CHECK_POLL_TIME)
            i += 1
        if self.outer.sm_shutdown.is_set():
            self.outer.publishState("RequestHash to Stopped")
            return 'to_stopped'
        self.outer.sync.reset()
        self.outer.publishState("RequestHash to Idle")
        return 'to_idle'


class RequestHashReply(smach.State):
    def __init__(self, outer):
        self.outer = outer
        smach.State.__init__(self, outcomes=['to_transmission_end',
                                             'to_get_data'],
                             input_keys=['in_answer'],
                             output_keys=['out_hash_list'])

    def execute(self, userdata):
        self.outer.publishState("GetHashReply Start")
        deserialized = du.deserialize_headers(userdata.in_answer)
        # Request every advertised header that is absent locally. The server
        # already applies LAST_MESSAGE or WHOLE_HISTORY when building GHEAD.
        # Exact matching also lets an interrupted history replay resume older
        # records after a newer record has already arrived.
        hash_list = self.outer.dbl.headers_not_in_local(deserialized,
                                                        newer=False)
        rospy.logdebug(f"======== - REQUESTHASH: {hash_list}")
        if len(hash_list):
            # We have hashes. Go get them
            # rospy.logdebug(f"{self.this_robot} - REQUESTHASH: Unique -> {hash_list}")
            userdata.out_hash_list = hash_list
            self.outer.publishState("GetHashReply to GetData")
            return 'to_get_data'
        # We have no hashes. Sync is complete
        self.outer.publishState("GetHashReply to TransmissionEnd")
        return 'to_transmission_end'


class GetData(smach.State):
    def __init__(self, outer):
        self.outer = outer
        smach.State.__init__(self, outcomes=['to_idle',
                                             'to_get_data_reply',
                                             'to_stopped'],
                             input_keys=['in_hash_list'],
                             output_keys=['out_hash_list',
                                          'out_req_hash',
                                          'out_answer'])

    def execute(self, userdata):
        self.outer.publishState("GetData Start")
        # Request current comm node
        comm = self.outer.get_comm_node()
        hash_list = userdata.in_hash_list.copy()
        # Get the first hash of the list, the one with the higher priority
        req_hash = hash_list.pop(0)
        rospy.logdebug(f"{comm.this_node} - Channel - GETDATA: {req_hash}")
        # Ask for hash
        msg = Comm_msgs.GDATA.name.encode() + req_hash
        self.outer.client_answer = None
        comm.connect_send_message(msg)
        # Wait for an answer in a polling fashion
        i = 0
        # Important: the <= is not a typo. We want one iteration more of the
        # loop to wait for the timeout
        while (i <= int(self.outer.client_timeout/CHECK_POLL_TIME)
               and not self.outer.sm_shutdown.is_set()):
            answer = self.outer.client_answer
            if answer is not None:
                userdata.out_hash_list = userdata.in_hash_list
                userdata.out_answer = answer
                userdata.out_req_hash = req_hash
                self.outer.publishState("GetData to GetDataReply")
                return 'to_get_data_reply'
            rospy.sleep(CHECK_POLL_TIME)
            i += 1
        if self.outer.sm_shutdown.is_set():
            self.outer.publishState("GetData to Stopped")
            return 'to_stopped'
        self.outer.sync.reset()
        self.outer.publishState("GetData to Idle")
        return 'to_idle'


class GetDataReply(smach.State):
    def __init__(self, outer):
        self.outer = outer
        smach.State.__init__(self, outcomes=['to_transmission_end',
                                             'to_get_more_data'],
                             input_keys=['in_hash_list',
                                         'in_answer',
                                         'in_req_hash'],
                             output_keys=['out_hash_list'])

    def execute(self, userdata):
        self.outer.publishState("GetDataReply Start")
        # store result in db
        dbm = du.unpack_data(userdata.in_req_hash, userdata.in_answer)
        hash_list = userdata.in_hash_list.copy()
        self.outer.dbl.add_modify_data(dbm)
        hash_list.remove(userdata.in_req_hash)
        # rospy.logdebug(f"HASH_LIST {hash_list} REQ_HASH {userdata.in_req_hash}")
        # Transition back
        if hash_list:
            userdata.out_hash_list = hash_list
            self.outer.publishState("GetDataReply to GetMoreData")
            return 'to_get_more_data'
        else:
            self.outer.publishState("GetDataReply to TransmissionEnd")
            return 'to_transmission_end'


class TransmissionEnd(smach.State):
    def __init__(self, outer):
        self.outer = outer
        smach.State.__init__(self, outcomes=['to_idle',
                                             'to_stopped'])

    def execute(self, userdata):
        self.outer.publishState("TransmissionEnd Start")
        # Request current comm node
        comm = self.outer.get_comm_node()
        rospy.logdebug(f"{comm.this_node} - Channel - DENDT")
        # Ask for hash
        msg = Comm_msgs.DENDT.name.encode() + self.outer.this_robot.encode()
        self.outer.client_answer = None
        comm.connect_send_message(msg)
        # Wait for an answer in a polling fashion
        i = 0
        # Important: the <= is not a typo. We want one iteration more of the
        # loop to wait for the timeout
        while (i <= int(self.outer.client_timeout/CHECK_POLL_TIME)
               and not self.outer.sm_shutdown.is_set()):
            answer = self.outer.client_answer
            if answer is not None:
                # We received an ACK
                self.outer.client_sync_complete_pub.publish(Time(rospy.get_rostime()))
                break
            rospy.sleep(CHECK_POLL_TIME)
            i += 1
        if self.outer.sm_shutdown.is_set():
            self.outer.publishState("TransmissionEnd to Stopped")
            return 'to_stopped'
        self.outer.sync.reset()
        self.outer.publishState("TransmissionEnd to Idle")
        return 'to_idle'


# - - - - - - - - - - - - - - - - - - - - - - - - - - - - - -
""" Bistable class. Allows the communication between an external method
in Channel and its state machine. The bistable will be set by a
method in Channel to trigger the synchronization, and it will be reset
inside the state machine """


class Bistable():
    def __init__(self):
        self.state = False
        self.lock = threading.Lock()

    def set(self):
        self.lock.acquire()
        self.state = True
        self.lock.release()

    def reset(self):
        self.lock.acquire()
        self.state = False
        self.lock.release()

    def get_state(self):
        return self.state


# - - - - - - - - - - - - - - - - - - - - - - - - - - - - - -
# Channel class

def _build_latest_topic_ids(robot_configs, topic_configs, robot_name):
    """Build the set of topic IDs that should use LAST_MESSAGE behaviour.

    Reads msg_history from topic_configs for the node type of `robot_name`.
    Returns a set of integer topic IDs whose msg_history == "LAST_MESSAGE".
    Topics with msg_history == "WHOLE_HISTORY" (or any other value) will NOT
    be in the returned set, meaning all their headers will be advertised during
    GHEAD instead of only the newest one.

    Args:
        robot_configs (dict): Robot configuration dictionary.
        topic_configs (dict): Topic configuration dictionary.
        robot_name (str): Name of this robot.

    Returns:
        set[int]: Topic IDs that should use LAST_MESSAGE filtering.
    """
    node_type = robot_configs[robot_name]["node-type"]
    topic_list = topic_configs.get(node_type, [])
    latest_ids = set()
    for idx, topic in enumerate(topic_list):
        # Default to LAST_MESSAGE when the field is absent so that behaviour
        # is unchanged for configs that have not yet been updated.
        msg_history = topic.get("msg_history", "LAST_MESSAGE")
        if msg_history == "LAST_MESSAGE":
            latest_ids.add(idx)
        # WHOLE_HISTORY → not added; all headers will be included for this topic
    return latest_ids


class Channel():
    def __init__(self, dbl, this_robot,
                 target_robot, robot_configs,
                 client_timeout, topic_configs=None):
        """
        Args:
            dbl: DBwLock instance.
            this_robot (str): Name of this robot.
            target_robot (str): Name of the peer robot.
            robot_configs (dict): Robot configuration dictionary.
            client_timeout (float|int): Communication timeout in seconds.
            topic_configs (dict, optional): Topic configuration dictionary.
                When provided, msg_history per topic is respected in GHEAD.
                When None, all topics fall back to LAST_MESSAGE (legacy behaviour).
        """
        # Check input arguments
        assert type(dbl) is db.DBwLock
        assert type(this_robot) is str
        assert type(target_robot) is str
        assert type(robot_configs) is dict
        assert type(client_timeout) is float or type(client_timeout) is int

        # Override smach logger to use rospy loggers
        # Use rospy.logdebug for smach info as it is too verbose
        # def set_loggers(info,warn,debug,error):
        smach.set_loggers(rospy.logdebug, rospy.logwarn,
                          rospy.logdebug, rospy.logerr)

        # Basic parameters of the communication channel
        self.this_robot = this_robot
        self.target_robot = target_robot
        self.dbl = dbl

        # Config file used to fetch configurations
        self.robot_configs = robot_configs

        # Client timeout defines the time before an answer is considered lost
        self.client_timeout = client_timeout

        # ------------------------------------------------------------------
        # Per-topic msg_history configuration
        # ------------------------------------------------------------------
        # latest_topic_ids: set of topic IDs that use LAST_MESSAGE semantics.
        # All other topic IDs use WHOLE_HISTORY (all headers advertised).
        # When topic_configs is not provided we fall back to the legacy
        # behaviour of treating every topic as LAST_MESSAGE.
        if topic_configs is not None:
            self.latest_topic_ids = _build_latest_topic_ids(
                robot_configs, topic_configs, this_robot)
            rospy.loginfo(
                f"{this_robot} - Channel - LAST_MESSAGE topic IDs: "
                f"{self.latest_topic_ids}"
            )
        else:
            # Legacy fallback: filter_latest=True for the whole DB
            self.latest_topic_ids = None
        # ------------------------------------------------------------------

        # Bistable used to start the synchronization. It will be enabled
        # by self.start_sync(), and it will be disabled inside the state
        # machine once the synchronization starts
        self.sync = Bistable()

        # Change to false before running the state machine. Otherwise,
        # when the SM reaches the idle state it will stop
        self.sm_shutdown = threading.Event()
        self.sm_shutdown.set()
        # The answer of the client will be written here
        self.client_answer = None
        # The pointer of the comm node will be stored here
        self.comm_node = None
        # Create state machine and add states
        self.sm = smach.StateMachine(outcomes=['failure', 'stopped'])

        # Create topic to notify that the transmission ended
        self.client_sync_complete_pub = rospy.Publisher(f"ddb/client_sync_complete/{self.target_robot}",
                                                        Time,
                                                        queue_size=20)
        self.server_sync_complete_pub = rospy.Publisher(f"ddb/server_sync_complete/{self.target_robot}",
                                                        Time,
                                                        queue_size=20)

        # Create a topic that prints the current state of the state machine
        self.sm_state_pub = rospy.Publisher(f"ddb/client_sm_state/{self.target_robot}",
                                            SM_state,
                                            queue_size=20)
        self.sm_state_count = 0

        with self.sm:
            smach.StateMachine.add('IDLE',
                                   Idle(self),
                                   transitions={'to_req_hash': 'REQ_HASH',
                                                'to_stopped': 'stopped'})
            smach.StateMachine.add('REQ_HASH',
                                   RequestHash(self),
                                   transitions={'to_idle': 'IDLE',
                                                'to_req_hash_reply': 'REQ_HASH_REPLY',
                                                'to_stopped': 'stopped'},
                                   remapping={'out_answer': 'sm_answer'})

            smach.StateMachine.add('REQ_HASH_REPLY',
                                   RequestHashReply(self),
                                   transitions={'to_transmission_end': 'TRANSMISSION_END',
                                                'to_get_data': 'GET_DATA'},
                                   remapping={'in_answer': 'sm_answer',
                                              'out_hash_list': 'sm_hash_list'})

            smach.StateMachine.add('GET_DATA',
                                   GetData(self),
                                   transitions={'to_idle': 'IDLE',
                                                'to_get_data_reply': 'GET_DATA_REPLY',
                                                'to_stopped': 'stopped'},
                                   remapping={'in_hash_list': 'sm_hash_list',
                                              'out_hash_list': 'sm_hash_list_2',
                                              'out_req_hash': 'sm_req_hash',
                                              'out_answer': 'sm_answer_2' })

            smach.StateMachine.add('GET_DATA_REPLY',
                                   GetDataReply(self),
                                   transitions={'to_transmission_end': 'TRANSMISSION_END',
                                                'to_get_more_data': 'GET_DATA'},
                                   remapping={'in_hash_list': 'sm_hash_list_2',
                                              'in_req_hash': 'sm_req_hash',
                                              'in_answer': 'sm_answer_2',
                                              'out_hash_list': 'sm_hash_list'})

            smach.StateMachine.add('TRANSMISSION_END',
                                   TransmissionEnd(self),
                                   transitions={'to_idle': 'IDLE',
                                                'to_stopped': 'stopped'})

    def publishState(self, msg):
        """ Publish the string msg (where the state message will be stored)
        with a timestamp"""
        assert type(msg) is str
        state_msg = SM_state()
        state_msg.header.stamp = rospy.Time.now()
        state_msg.header.frame_id = self.this_robot
        state_msg.header.seq = self.sm_state_count
        self.sm_state_count += 1
        state_msg.state = msg
        self.sm_state_pub.publish(state_msg)

    def run(self):
        """ Configures the zmq_comm_node and also starts the state
        machine thread"""
        # The comm node needs to be created first, as it may be required
        # by the SM
        self.comm_node = zmq_comm_node.Comm_node(self.this_robot,
                                                 self.target_robot,
                                                 self.robot_configs,
                                                 self.callback_client,
                                                 self.callback_server,
                                                 self.client_timeout)
        # Unset this flag before starting the SM thread
        self.sm_shutdown.clear()
        self.th = threading.Thread(target=self.sm_thread, args=())
        self.th.setDaemon(True)
        self.th.start()

    def stop(self):
        # Set the flag and wait until the state machine finishes
        self.sm_shutdown.set()
        self.th.join()

    def sm_thread(self):
        # Start the state machine and wait until it ends
        rospy.logwarn(f"Channel {self.this_robot} -> {self.target_robot} started")
        outcome = self.sm.execute()
        exit_msg = f"Channel {self.this_robot} -> {self.target_robot}" + \
            f" finished with outcome: {outcome}"
        if outcome == 'failure':
            rospy.logerr(exit_msg)
        elif outcome == 'stopped':
            rospy.logwarn(exit_msg)
        # Terminate the comm node once the state machine ends
        self.comm_node.terminate()

    def get_comm_node(self):
        if not self.comm_node:
            rospy.logerr("Requesting for an empty comm node")
            rospy.signal_shutdown("Requesting for an empty comm node")
            rospy.spin()
        return self.comm_node

    def trigger_sync(self):
        if self.sync.get_state():
            rospy.logwarn(f"{self.this_robot} <- {self.target_robot}: Channel Busy")
        else:
            self.sync.set()

    def callback_client(self, msg):
        if msg is not None:
            rospy.logdebug(f"{self.this_robot} - Channel - CALLBACK_CLIENT: len: {len(msg)}")
        else:
            rospy.logdebug(f"{self.this_robot} - Channel - CALLBACK_CLIENT - None")
        self.client_answer = msg

    def callback_server(self, msg):
        """Server-side handler for incoming ZMQ messages.

        GHEAD handling is the only part that changed from the original.

        Original behaviour (bug):
            headers = self.dbl.get_header_list(filter_latest=True)
            → Always returned only the newest header per topic, regardless of
              the msg_history field in topic_configs. This caused all older
              keyframes to be invisible to peers.

        New behaviour:
            - Topics with msg_history == "LAST_MESSAGE" (pose, goal, …):
              only the latest header is advertised (same as before).
            - Topics with msg_history == "WHOLE_HISTORY" (lidar_keyframes, …):
              ALL headers are advertised so the peer can request every keyframe
              it has not yet received.
            - If topic_configs was not provided to Channel (legacy), we fall
              back to filter_latest=True for the whole DB.
        """
        rospy.logdebug(f"{self.this_robot} - Channel - CALLBACK_SERVER: {msg}")
        header = msg[:CODE_LENGTH].decode()
        data = msg[CODE_LENGTH:]

        if header == Comm_msgs.GHEAD.name:
            # ------------------------------------------------------------------
            # Build the header list to advertise to the peer.
            #
            # self.latest_topic_ids is None  → legacy: filter_latest=True
            # self.latest_topic_ids is a set → per-topic control:
            #     topic IDs in the set   → LAST_MESSAGE (only newest header)
            #     topic IDs not in set   → WHOLE_HISTORY (all headers)
            # ------------------------------------------------------------------
            if self.latest_topic_ids is None:
                # Legacy fallback: treat every topic as LAST_MESSAGE
                headers = self.dbl.get_header_list(filter_latest=True)
            else:
                # Per-topic: pass the set of LAST_MESSAGE topic IDs.
                # get_header_list() will use WHOLE_HISTORY for topics not in the set.
                headers = self.dbl.get_header_list(
                    filter_latest=None,
                    latest_topic_ids=self.latest_topic_ids
                )

            rospy.logdebug(
                f"{self.this_robot} - Channel - Sending {len(headers)} headers"
            )
            rospy.logdebug(f"{self.this_robot} - Channel - {headers}")
            serialized = du.serialize_headers(headers)
            return serialized

        if header == Comm_msgs.GDATA.name:
            r_header = data
            # Returns a packed data for the requires header
            # One header at a time
            if len(data) != HEADER_LENGTH:
                rospy.logerr(f"{self.this_robot} - Wrong header length: {len(data)}")
                return Comm_msgs.SERRM.name.encode()
            try:
                dbm = self.dbl.find_header(r_header)
                packed = du.pack_data(dbm)
                return packed
            except Exception:
                rospy.logerr(f"{self.this_robot} - Header not found: {r_header}")
                return Comm_msgs.SERRM.name.encode()

        if header == Comm_msgs.DENDT.name:
            target = data
            if target.decode() != self.target_robot:
                print(f"{self.this_robot} - Channel - Wrong DENDT -" +
                             f" Target: {target.decode()} - " +
                             f"My target: {self.target_robot}")
            self.server_sync_complete_pub.publish(Time(rospy.get_rostime()))
            return "Ack".encode()

        return Comm_msgs.SERRM.name.encode()
