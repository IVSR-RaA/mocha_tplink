#!/usr/bin/env python3
import os
import sys

import rospkg
import rospy
import yaml
import mocha_core.msg

import mocha_core.srv


def select_records_for_publication(records, msg_history, last_timestamp):
    """Select unseen database records according to the topic history policy."""
    ordered = sorted(
        records,
        key=lambda record: (
            record["timestamp"].secs,
            record["timestamp"].nsecs,
            record["header"],
        ),
    )
    if msg_history == "WHOLE_HISTORY":
        return ordered
    if not ordered or ordered[-1]["timestamp"] <= last_timestamp:
        return []
    return [ordered[-1]]


class TopicPublisher():
    def __init__(self, this_robot, target, msg_history="WHOLE_HISTORY"):
        self.this_robot = this_robot

        # Service configuration
        self.__select_service = "integrate_database/SelectDB"
        self.__get_header_service = "integrate_database/GetDataHeaderDB"

        try:
            rospy.wait_for_service(self.__select_service)
            rospy.wait_for_service(self.__get_header_service)
        except rospy.ROSInterruptException as exc:
            rospy.logdebug("Service did not process request: " +
                           str(exc))
            rospy.signal_shutdown("Service did not process request")
            rospy.spin()
        self.__select_db = rospy.ServiceProxy(
            self.__select_service, mocha_core.srv.SelectDB
        )

        self.__get_header_db = rospy.ServiceProxy(
            self.__get_header_service, mocha_core.srv.GetDataHeaderDB
        )

        # List of robots to pull
        self.__robot_list = []

        # Publisher creation
        self.publishers = {}
        self.header_pub = rospy.Publisher("ddb/topic_publisher/headers",
                                          mocha_core.msg.Header_pub,
                                          queue_size=10)
        for t in target:
            if len(t) == 5:
                robot, robot_id, topic, topic_id, obj = t
                topic_history = msg_history
            else:
                robot, robot_id, topic, topic_id, obj, topic_history = t
            if robot_id not in self.__robot_list:
                self.__robot_list.append(robot_id)
            self.publishers[(robot_id, topic_id)] = {
                "pub": rospy.Publisher(f"/{robot}{topic}", obj, queue_size=10),
                "ts": rospy.Time(1, 0),
                "msg_history": topic_history,
            }

    def run(self):
        rospy.loginfo(f"{self.this_robot} - Topic Publisher - Started")
        rate = rospy.Rate(10)
        processed_headers = set()
        while not rospy.is_shutdown():
            for robot_id in self.__robot_list:
                try:
                    answ = self.__select_db(robot_id, None, None)
                except rospy.ServiceException as exc:
                    rospy.logdebug(f"Service did not process request {exc}")
                    continue
                returned_headers = du.deserialize_headers(answ.headers)
                if len(returned_headers) == 0:
                    continue

                headers_to_get = [
                    header for header in returned_headers
                    if header not in processed_headers
                ]
                records_by_topic = {}
                for get_header in headers_to_get:
                    rospy.logdebug(f"Getting headers {get_header}")
                    try:
                        answ = self.__get_header_db(get_header)
                    except rospy.ServiceException as exc:
                        rospy.logerr("Service did not process request: " +
                                     str(exc))
                        continue

                    ans_robot_id, ans_topic_id, ans_ts, ans_data = du.parse_answer(answ,
                                                                                   msg_types)
                    topic_key = (ans_robot_id, ans_topic_id)
                    processed_headers.add(get_header)
                    if topic_key not in self.publishers:
                        rospy.logwarn(
                            f"No publisher for robot_id={ans_robot_id}, "
                            f"topic_id={ans_topic_id}"
                        )
                        continue
                    records_by_topic.setdefault(topic_key, []).append({
                        "header": get_header,
                        "timestamp": ans_ts,
                        "data": ans_data,
                    })

                for topic_key, records in records_by_topic.items():
                    publisher = self.publishers[topic_key]
                    selected_records = select_records_for_publication(
                        records,
                        publisher["msg_history"],
                        publisher["ts"],
                    )
                    for record in selected_records:
                        assert isinstance(
                            record["data"], publisher["pub"].data_class
                        )
                        publisher["pub"].publish(record["data"])
                        self.header_pub.publish(record["header"])
                        if record["timestamp"] > publisher["ts"]:
                            publisher["ts"] = record["timestamp"]
                        rospy.logdebug(
                            f"Publishing robot_id={topic_key[0]}, "
                            f"topic_id={topic_key[1]}, "
                            f"history={publisher['msg_history']}"
                        )
            rate.sleep()


if __name__ == "__main__":
    rospy.init_node("mocha_core_publisher", anonymous=False)

    # Get the mocha_core path
    rospack = rospkg.RosPack()
    ddb_path = rospack.get_path('mocha_core')
    scripts_path = os.path.join(ddb_path, "scripts/core")
    sys.path.append(scripts_path)
    import database_utils as du

    # Get robot from the parameters
    this_robot = rospy.get_param("~robot_name")

    # Get the robot_config path and generate the robot_configs object
    robot_configs_default = os.path.join(ddb_path,
                                         "config/testConfigs/robot_configs.yaml")
    robot_configs_path = rospy.get_param("~robot_configs", robot_configs_default)
    with open(robot_configs_path, 'r') as f:
        robot_configs = yaml.load(f, Loader=yaml.FullLoader)
    if this_robot not in robot_configs.keys():
        rospy.logerr(f"Robot {this_robot} not in robot_configs")
        rospy.signal_shutdown("Robot not in robot_configs")
        rospy.spin()


    # Get the topic_configs path and generate the topic_configs object
    topic_configs_default = os.path.join(ddb_path,
                                         "config/testConfigs/topic_configs.yaml")
    topic_configs_path = rospy.get_param("~topic_configs", topic_configs_default)
    with open(topic_configs_path, 'r') as f:
        topic_configs = yaml.load(f, Loader=yaml.FullLoader)

    # Get msg_types dict used to publish the topics
    msg_types = du.msg_types(robot_configs, topic_configs)

    # Flip the dict so that we have name: obj
    msg_objects = {}
    # for msg in msg_types:
    #     msg_objects[msg_types[msg]["name"]] = msg_types[msg]["obj"]

    list_of_topics = set()

    # Iterate for each robot in robot_configs, and generate the topics
    for robot in robot_configs.keys():
        robot_id = du.get_robot_id_from_name(robot_configs, robot)
        robot_type = robot_configs[robot]["node-type"]
        topic_list = topic_configs[robot_type]
        for topic_id, topic in enumerate(topic_list):
            msg_topic = topic["msg_topic"]
            obj = msg_types[robot_id][topic_id]["obj"]
            msg_history = topic.get("msg_history", "LAST_MESSAGE")
            robot_tuple = (
                robot,
                robot_id,
                msg_topic,
                topic_id,
                obj,
                msg_history,
            )
            list_of_topics.add(robot_tuple)

    pub = TopicPublisher(this_robot, list_of_topics)
    pub.run()
