#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckpgq/parser/path_element.hpp"
#include "duckpgq/parser/path_reference.hpp"

namespace duckdb {

bool PathElement::Equals(const PathReference *other_p) const {
	if (!PathReference::Equals(other_p)) {
		return false;
	}
	auto other = dynamic_cast<const PathElement *>(other_p);
	if (!other) {
		return false;
	}
	if (match_type != other->match_type) {
		return false;
	}
	if (label != other->label) {
		return false;
	}
	if (label_disjunction != other->label_disjunction) {
		return false;
	}
	if (variable_binding != other->variable_binding) {
		return false;
	}
	if (anonymous != other->anonymous) {
		return false;
	}

	return true;
}

void PathElement::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "match_type", uint8_t(match_type));
	serializer.WriteProperty(101, "label", label);
	serializer.WriteProperty(102, "variable_binding", variable_binding);
	serializer.WritePropertyWithDefault(103, "anonymous", anonymous, false);
	serializer.WritePropertyWithDefault(104, "label_disjunction", label_disjunction);
}

unique_ptr<PathReference> PathElement::Deserialize(Deserializer &deserializer) {
	auto result = make_uniq<PathElement>(PGQPathReferenceType::PATH_ELEMENT);
	uint8_t match_type = uint8_t(PGQMatchType::MATCH_VERTEX);
	deserializer.ReadProperty(100, "match_type", match_type);
	result->match_type = PGQMatchType(match_type);
	deserializer.ReadProperty(101, "label", result->label);
	deserializer.ReadProperty(102, "variable_binding", result->variable_binding);
	result->anonymous = deserializer.ReadPropertyWithExplicitDefault<bool>(103, "anonymous", false);
	deserializer.ReadPropertyWithDefault(104, "label_disjunction", result->label_disjunction);
	return std::move(result);
}

unique_ptr<PathReference> PathElement::Copy() {
	auto result = make_uniq<PathElement>(PGQPathReferenceType::PATH_ELEMENT);
	result->path_reference_type = path_reference_type;
	result->match_type = match_type;
	result->label = label;
	result->label_disjunction = label_disjunction;
	result->variable_binding = variable_binding;
	result->anonymous = anonymous;
	return std::move(result);
}

string PathElement::FillerToString() const {
	string result = anonymous ? string() : SQLIdentifier::ToString(variable_binding);
	if (!label_disjunction.empty()) {
		result += ":" + StringUtil::Join(label_disjunction, label_disjunction.size(), "|",
		                                 [](const string &name) { return SQLIdentifier::ToString(name); });
	} else if (!label.empty()) {
		result += ":" + SQLIdentifier::ToString(label);
	}
	return result;
}

string PathElement::ToStringWithFiller(const string &filler) const {
	switch (match_type) {
	case PGQMatchType::MATCH_VERTEX:
		return "(" + filler + ")";
	case PGQMatchType::MATCH_EDGE_ANY:
		return "-[" + filler + "]-";
	case PGQMatchType::MATCH_EDGE_LEFT:
		return "<-[" + filler + "]-";
	case PGQMatchType::MATCH_EDGE_RIGHT:
		return "-[" + filler + "]->";
	case PGQMatchType::MATCH_EDGE_LEFT_RIGHT:
		return "<-[" + filler + "]->";
	}
	return "";
}

string PathElement::ToString() const {
	return ToStringWithFiller(FillerToString());
}

} // namespace duckdb
