"""make_name_aws_safe() makes a name of any hash, and a name that it already made stays as it was. The test here is AI-authored (Claude Code)."""

import strif

from awsimple.pubsub import AWS_SAFE_NAME_MAX_LENGTH, AWS_SAFE_NAME_MIN_LENGTH, make_name_aws_safe

# Names whose hashes have 29 and 30 characters in base 36, not the full 31 (about 1 name in 1000 and 1 in 30 are like that).
HASH_OF_29_NAME = "96c733278f3b4aabbca7b5cdb36d883a"
HASH_OF_30_NAME = "name-14"


# AI-GENERATED TEST (Claude Code) - delete this line to make this test human-owned.
def test_pubsub_make_name_aws_safe_length():
    assert (AWS_SAFE_NAME_MIN_LENGTH, AWS_SAFE_NAME_MAX_LENGTH) == (30, 31)

    # A hash of 29 characters, for which make_name_aws_safe() raised AssertionError, is padded to 30.
    hash_of_29 = strif.hash_string(HASH_OF_29_NAME).base36.strip()
    assert len(hash_of_29) == 29
    assert make_name_aws_safe(HASH_OF_29_NAME) == "0" + hash_of_29

    # A hash of 30 characters is the name as it is, as it was before: the SNS topic or SQS queue of that name exists.
    hash_of_30 = strif.hash_string(HASH_OF_30_NAME).base36.strip()
    assert len(hash_of_30) == 30
    assert make_name_aws_safe(HASH_OF_30_NAME) == hash_of_30

    # So is a hash of the full 31 characters.
    assert make_name_aws_safe("ab") == "phbce4exwcst2t3d0hqd8k81nc27kd8"

    # Many names: every one is the hash as it is unless that is shorter than 30 characters, and none is another's.
    names = set()
    lengths = set()
    for number in range(5000):
        name = make_name_aws_safe(f"name-{number}")
        hash_base36 = strif.hash_string(f"name-{number}").base36.strip()
        assert name == hash_base36.zfill(30)
        assert name == hash_base36 or len(hash_base36) < 30
        names.add(name)
        lengths.add(len(name))
    assert len(names) == 5000
    assert lengths == {30, 31}
